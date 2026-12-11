"""Transit layer tests with synthetic GTFS Realtime messages and timetables."""

import datetime as dt
import io
import json
import zipfile

import pyarrow as pa
import pyarrow.parquet as pq
from google.transit import gtfs_realtime_pb2

from movement import cli, grid, transit, transit_feeds, transit_routes
from movement.adapters import gtfs_rt

T0 = int(dt.datetime(2026, 12, 10, 8, 12, tzinfo=dt.timezone.utc).timestamp())


def message(vehicles, header_ts=T0):
    m = gtfs_realtime_pb2.FeedMessage()
    m.header.gtfs_realtime_version = "2.0"
    m.header.timestamp = header_ts
    for i, v in enumerate(vehicles):
        e = m.entity.add()
        e.id = str(i)
        vp = e.vehicle
        if v.get("pos", True):
            vp.position.latitude, vp.position.longitude = v.get("lat", 52.0), v.get("lon", 4.0)
            if "speed" in v:
                vp.position.speed = v["speed"]
        if "ts" in v:
            vp.timestamp = v["ts"]
        if "id" in v:
            vp.vehicle.id = v["id"]
        if "route" in v:
            vp.trip.route_id = v["route"]
        if "trip" in v:
            vp.trip.trip_id = v["trip"]
        if "stop" in v:
            vp.stop_id = v["stop"]
    return m.SerializeToString()


def test_parse_filters_and_dedupes():
    blob = message([
        {"id": "a", "route": "R1", "ts": T0 - 30, "speed": 8.0},
        {"id": "a", "route": "R1", "ts": T0 - 5, "lat": 52.01},   # newer report of the same vehicle
        {"id": "b", "trip": "T9", "ts": T0 - 1200},                 # stale
        {"id": "c", "pos": False, "ts": T0},                        # stop-based, no coordinates
        {"id": "d", "ts": T0 + 900},                                # clock far ahead
        {"id": "e", "lat": 0.0, "lon": 0.0, "ts": T0},              # null island
        {"id": "f"},                                                # no own timestamp: header's
    ])
    recs, st = gtfs_rt.parse(blob, "feed1", T0)
    assert sorted(r["vehicle_id"] for r in recs) == ["a", "f"]
    a = [r for r in recs if r["vehicle_id"] == "a"][0]
    assert a["lat"] - 52.01 < 1e-4 and a["speed_mps"] is None
    assert (st["stale"], st["no_position"], st["future"], st["vehicles"], st["with_route"]) == (1, 2, 1, 2, 1)
    t = gtfs_rt.to_table(recs)
    assert t.schema == gtfs_rt.OBS and t.num_rows == 2


def test_stop_only_vehicles_are_placed_at_their_stop():
    blob = message([{"id": "s1", "pos": False, "stop": "R16N", "trip": "A1", "ts": T0 - 20},
                    {"id": "s2", "pos": False, "stop": "NOPE", "ts": T0 - 20},
                    {"id": "g1", "ts": T0 - 20}])
    recs, st = gtfs_rt.parse(blob, "nyc", T0)
    assert (st["vehicles"], st["stop_only"]) == (1, 2)
    o = gtfs_rt.to_table(recs)
    placed = transit.place_at_stops(o, {"nyc": {"routes": {}, "stops": {"R16N": [40.7547, -73.9864]}}})
    rows = {r["vehicle_id"]: r for r in placed.to_pylist()}
    assert set(rows) == {"s1", "g1"}
    assert rows["s1"]["at_stop"] and abs(rows["s1"]["lat"] - 40.7547) < 1e-4 and not rows["g1"]["at_stop"]
    t = transit.obs_to_tracks(placed, [1, 1])
    assert [r["interpolated"] for r in t.to_pylist()] == [r["at_stop"] for r in placed.to_pylist()]


def test_kinds():
    cases = {2: "rail", 109: "rail", 1: "metro", 401: "metro", 0: "tram", 900: "tram", 3: "bus", 700: "bus",
             11: "bus", 4: "ferry", 1200: "ferry", 6: "other", 7: "other", None: "unknown"}
    assert {k: transit.kind(k) for k in cases} == cases


FEEDS = {
    "open1": {"id": "open1", "licence": "open", "attribution": "Open One"},
    "cnt1": {"id": "cnt1", "licence": "counts", "attribution": "Count One"},
    "rail1": {"id": "rail1", "licence": "open", "attribution": "Rail One", "default_route_type": 2},
}
ROUTES = {"open1": {"routes": {"R1": 0, "R2": 3}, "trips": {"T5": "R1"}}, "cnt1": {"routes": {"B": 3}}}


def obs(rows, sweep_ts=T0):
    return gtfs_rt.to_table([{"sweep_ts": sweep_ts, "ts": sweep_ts - 10, "bearing": None, "speed_mps": None,
                              "route_id": None, "trip_id": None, "label": None, "stop_id": None, **r}
                             for r in rows])


def test_route_type_resolution():
    o = obs([
        {"feed": "open1", "vehicle_id": "1", "lat": 52, "lon": 4, "route_id": "R2"},
        {"feed": "open1", "vehicle_id": "2", "lat": 52, "lon": 4, "trip_id": "T5"},
        {"feed": "rail1", "vehicle_id": "3", "lat": 60, "lon": 25},
        {"feed": "cnt1", "vehicle_id": "4", "lat": 40, "lon": -74, "route_id": "nope"},
    ])
    # the last vehicle's route is unknown, but cnt1's timetable is all buses
    assert transit.route_types(o, ROUTES, FEEDS) == [3, 0, 2, 3]


def test_bus_speed_signal():
    o = obs([
        {"feed": "cnt1", "vehicle_id": "1", "lat": 52.0, "lon": 4.0, "route_id": "B", "speed_mps": 6.0},
        {"feed": "cnt1", "vehicle_id": "2", "lat": 52.0, "lon": 4.0001, "route_id": "B", "speed_mps": 4.0},
        {"feed": "cnt1", "vehicle_id": "3", "lat": 52.0, "lon": 4.0002, "route_id": "B", "speed_mps": 0.0},
        {"feed": "open1", "vehicle_id": "4", "lat": 52.0, "lon": 4.0003, "route_id": "R1", "speed_mps": 9.0},
    ])
    g = transit.sweep_grid(o, ROUTES, FEEDS)
    r = g.to_pylist()[0]
    assert (r["bus_moving_n"], r["bus_speed_sum_mps"]) == (2, 10.0)          # tram and stopped bus excluded
    d = transit.day_grid(g).to_pylist()[0]
    assert d["bus_speed_minutes"] == 60 and d["bus_speed_sum_mps"] == 300.0  # mean 5 m/s


def test_feed_default_from_dominant_kind():
    bus_only = {"routes": {str(i): 3 for i in range(19)} | {"x": 0}}      # 95% buses
    mixed = {"routes": {"a": 3, "b": 3, "c": 0, "d": 0}}
    assert transit.feed_default(None, bus_only) == 3
    assert transit.feed_default(None, mixed) is None
    assert transit.feed_default({"default_route_type": 2}, mixed) == 2
    o = obs([{"feed": "cnt1", "vehicle_id": "9", "lat": 40, "lon": -74, "route_id": "unmatched"}])
    assert transit.route_types(o, {"cnt1": bus_only}, FEEDS) == [3]


def test_public_tracks_and_grid():
    o = obs([
        {"feed": "open1", "vehicle_id": "1", "lat": 52.0, "lon": 4.0, "route_id": "R1", "speed_mps": 6.0},
        {"feed": "cnt1", "vehicle_id": "2", "lat": 52.0, "lon": 4.0001, "route_id": "B", "speed_mps": 0.0},
        {"feed": "rail1", "vehicle_id": "3", "lat": 60.2, "lon": 24.9},
        {"feed": "unlisted", "vehicle_id": "4", "lat": 52.0, "lon": 4.0},
    ])
    t = transit.public_tracks(o, ROUTES, FEEDS)
    assert t.schema == transit.TRACKS_TRANSIT
    rows = {r["entity_id"]: r for r in t.to_pylist()}
    assert set(rows) == {"open1/1", "rail1/3"}
    assert rows["open1/1"]["kind"] == "tram" and rows["open1/1"]["moving"]
    assert rows["rail1/3"]["kind"] == "rail" and not rows["rail1/3"]["moving"]
    g = transit.sweep_grid(o, ROUTES, FEEDS)
    assert sum(g.column("vehicles").to_pylist()) == 3          # the unlisted feed is not counted
    big = max(g.to_pylist(), key=lambda r: r["vehicles"])
    assert (big["vehicles"], big["moving"], big["tram"], big["bus"]) == (2, 1, 1, 1)
    assert big["bus_moving_n"] == 0 and big["bus_speed_sum_mps"] is None   # the bus there is stopped
    assert big["bucket_ts"] == dt.datetime(2026, 12, 10, 8, 0, tzinfo=dt.timezone.utc)
    d = transit.day_grid(g)
    assert d.schema == transit.GRID_TRANSIT
    assert sum(d.column("large_minutes").to_pylist()) == 30 and sum(d.column("entity_minutes").to_pylist()) == 90
    assert grid.rollup(d, 2, 60).schema == transit.GRID_TRANSIT


def timetable_zip(routes, trips) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("gtfs/stops.txt", "stop_id,stop_name,stop_lat,stop_lon\nS1,Stop,52.1,4.2\n")
        z.writestr("gtfs/routes.txt", "﻿route_id,route_type\n" + "".join(f"{a},{b}\n" for a, b in routes))
        z.writestr("gtfs/trips.txt", "route_id,service_id,trip_id\n" + "".join(f"{r},S,{t}\n" for t, r in trips))
    return buf.getvalue()


def test_routes_map(monkeypatch, tmp_path):
    zips = {"http://x/a.zip": timetable_zip([("R1", 0), ("R2", "3")], [("T5", "R1")]),
            "http://x/b.zip": timetable_zip([("B", 700)], [])}

    def fake_download(url, timeout=180):
        p = tmp_path / url.rsplit("/", 1)[-1]
        p.write_bytes(zips[url])
        return str(p)

    monkeypatch.setattr(transit_routes, "_download", fake_download)
    feeds = [{"id": "open1", "static": ["http://x/a.zip"]}, {"id": "cnt1", "static": ["http://x/b.zip"]},
             {"id": "gone", "static": ["http://x/missing.zip"]}]
    run = {"per_feed": [{"id": "open1", "vehicles": 10, "with_route": 1, "with_trip": 9},
                        {"id": "cnt1", "vehicles": 0, "stop_only": 5}]}
    previous = {"feeds": {"gone": {"routes": {"Z": 2}}}}
    doc, st = transit_routes.build(feeds, previous, run, workers=2)
    assert doc["feeds"]["open1"] == {"routes": {"R1": 0, "R2": 3}, "trips": {"T5": "R1"}}
    assert doc["feeds"]["cnt1"] == {"routes": {"B": 700}, "stops": {"S1": [52.1, 4.2]}}
    assert doc["feeds"]["gone"] == {"routes": {"Z": 2}}       # kept from the previous map
    assert st["downloaded"] == 2 and st["failed"] == 1
    path = tmp_path / "routes.json.gz"
    transit_routes.save(doc, str(path))
    assert transit_routes.load(str(path)) == doc


def test_feed_list_from_atlas(tmp_path):
    (tmp_path / "feeds").mkdir()
    dmfr = {"feeds": [
        {"id": "f-s", "spec": "gtfs", "urls": {"static_current": "http://s/gtfs.zip"},
         "operators": [{"onestop_id": "o-1", "name": "City Trams", "associated_feeds": [{"feed_onestop_id": "f-s~rt"}]}]},
        {"id": "f-s~rt", "spec": "gtfs-rt", "urls": {"realtime_vehicle_positions": "http://s/vp.pb"},
         "license": {"spdx_identifier": "CC-BY-4.0"}},
        {"id": "f-k~rt", "spec": "gtfs-rt", "urls": {"realtime_vehicle_positions": "http://k/vp.pb"},
         "authorization": {"type": "header"}},
        {"id": "f-n~rt", "spec": "gtfs-rt", "urls": {"realtime_vehicle_positions": "http://n/vp.pb"},
         "license": {"create_derived_product": "no"}},
        {"id": "f-u~rt", "spec": "gtfs-rt", "urls": {"realtime_vehicle_positions": "http://u/vp.pb"}},
    ]}
    (tmp_path / "feeds" / "x.dmfr.json").write_text(json.dumps(dmfr))
    out = {f["id"]: f for f in transit_feeds.build(str(tmp_path))}
    assert set(out) == {"f-s~rt", "f-u~rt"} | {f["id"] for f in transit_feeds.EXTRA_FEEDS}
    assert out["f-s~rt"]["licence"] == "open" and out["f-s~rt"]["static"] == ["http://s/gtfs.zip"]
    assert out["f-s~rt"]["attribution"] == "Data: City Trams"
    assert out["f-u~rt"]["licence"] == "counts"


def test_transit_day_end_to_end(tmp_path, monkeypatch):
    chunks = tmp_path / "chunks"
    chunks.mkdir()
    for minute in (12, 42):
        ts = int(dt.datetime(2026, 12, 10, 8, minute, tzinfo=dt.timezone.utc).timestamp())
        o = obs([{"feed": "open1", "vehicle_id": "1", "lat": 52.0, "lon": 4.0, "route_id": "R1"},
                 {"feed": "cnt1", "vehicle_id": "2", "lat": 52.0, "lon": 4.0, "route_id": "B"}], ts)
        stem = chunks / f"transit-2026-12-10T08{minute:02d}"
        pq.write_table(transit.public_tracks(o, ROUTES, FEEDS), f"{stem}-tracks-open.parquet")
        g = transit.sweep_grid(o, ROUTES, FEEDS)
        if minute == 12:  # written before the bus-speed columns existed
            g = g.drop_columns(["bus_speed_sum_mps", "bus_moving_n"])
        pq.write_table(g, f"{stem}-grid.parquet")
        (chunks / f"{stem.name}-run.json").write_text(json.dumps({
            "sweep_ts": f"2026-12-10T08:{minute:02d}:00Z", "vehicles": 2, "feeds": 3, "feeds_ok": 3,
            "by_kind": {"tram": 1, "bus": 1}, "attribution": ["Open One"]}))
    args = type("A", (), {"date": dt.date(2026, 12, 10), "chunks": str(chunks), "out": str(tmp_path / "out")})
    st = cli.transit_day(args)
    assert st["sweeps"] == 2 and st["public_rows"] == 2 and st["public_vehicles"] == 1
    assert st["summary"]["vehicles_mean"] == 2.0 and st["summary"]["tram_mean"] == 1.0
    assert "Open One" in st["attribution"] and "Count One" not in st["attribution"]
    web = json.loads((tmp_path / "out/web/transit/2026-12-10.json").read_text())
    assert web["mode"] == "transit" and len(web["frames"]) == 2
