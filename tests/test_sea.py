"""Sea layer tests. Fixtures are synthetic, shaped like Open Waters responses."""

import datetime as dt
import json
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from movement import cli, frames, grid, sea
from movement.adapters import openwaters_ais as ow
from movement.schema import GRID_SEA, TRACKS_SEA

T0 = int(dt.datetime(2026, 12, 10, 10, 7, tzinfo=dt.timezone.utc).timestamp())


def feat(mmsi, lat, lon, source, seen="2026-12-10T10:05:00Z", sog=12.3, cog=90.0, heading=88,
         type_=70, kind="vessel", **extra):
    props = {"mmsi": mmsi, "kind": kind, "source": source, "seen": seen, "sog": sog, "cog": cog,
             "heading": heading, "type": type_, "name": f"SHIP {mmsi}", "flag": "NO", "msg_type": 1,
             "length": 120, "draught": 6.5, "imo": 9000000 + mmsi % 1000, "nav_status": 0, **extra}
    props = {k: v for k, v in props.items() if v is not None}
    return {"type": "Feature", "id": mmsi, "geometry": {"type": "Point", "coordinates": [lon, lat]},
            "properties": props}


def test_to_records_filters_and_parses():
    feats = [
        feat(1, 60.0, 5.0, "barentswatch"),
        feat(2, 60.1, 5.1, "aisstream"),                  # no reuse terms: dropped
        feat(3, 0.0, 0.0, "aishub"),                       # null island
        feat(4, 61.0, 6.0, "aishub", heading=511),         # 511 = no heading
        {"type": "Feature", "id": 5, "geometry": None, "properties": {"mmsi": 5, "source": "aishub"}},
        feat(6, 61.0, 6.0, "station:ed25519:abc", seen=None),  # no time
        feat(8, -88.7, 90.2, "station:ed25519:abc"),        # on the ice sheet
        feat(10, -62.1, -58.4, "station:ed25519:abc"),      # Antarctic Peninsula: real
    ]
    recs = ow.to_records(feats, T0)
    assert [r["mmsi"] for r in recs] == [1, 4, 10]
    r = recs[0]
    assert r["seen"] == T0 - 120 and r["ship_type"] == 70 and r["true_heading"] == 88
    assert recs[1]["true_heading"] is None
    t = ow.to_table(recs)
    assert t.schema == ow.OBS and t.num_rows == 3


def test_licence_split():
    assert ow.redistributable("barentswatch")
    assert ow.redistributable("digitraffic")
    assert ow.redistributable("station:ed25519:m4-7SUj")
    assert not ow.redistributable("aishub")
    assert not ow.redistributable("udp")
    assert not ow.redistributable("aisstream")


def test_world_tiles_respect_area_cap():
    tiles = ow.world_tiles()
    assert len(tiles) == 648
    assert all((c - a) * (d - b) <= 100 for a, b, c, d in tiles)
    assert min(t[0] for t in tiles) == -90 and max(t[3] for t in tiles) == 180


def test_sweep_dedupes_and_counts(monkeypatch):
    pages = {
        (60, 0, 70, 10): {"attribution": {"barentswatch": "Open Waters AIS (https://openwaters.io/ais/). BW.",
                                          "aisstream": "x"},
                          "features": [feat(1, 60.0, 9.99, "barentswatch", seen="2026-12-10T10:01:00Z"),
                                       feat(2, 61.0, 5.0, "aisstream"),
                                       feat(3, 62.0, 5.0, "aishub")]},
        (60, 10, 70, 20): {"features": [feat(1, 60.0, 10.0, "aishub", seen="2026-12-10T10:04:00Z"),
                                        feat(7, 61.0, 15.0, "station:ed25519:abc")]},
    }
    monkeypatch.setattr(ow, "fetch_tile", lambda tile, max_age: pages[tile])
    t, st = ow.sweep(list(pages), rps=1000, sweep_ts=T0)
    assert sorted(t.column("mmsi").to_pylist()) == [1, 3, 7]
    one = [r for r in t.to_pylist() if r["mmsi"] == 1][0]
    assert one["source"] == "aishub"  # the later of the two reports
    assert st["vessels"] == 3 and st["left_out_aisstream"] == 1
    assert st["by_feed"] == {"aishub": 2, "station": 1}
    assert st["republishable"] == 1
    assert "aisstream" not in st["attribution"]
    assert st["per_tile"] == {"60,0,70,10": 3, "60,10,70,20": 2}


def test_ship_classes():
    cases = {70: "cargo", 79: "cargo", 80: "tanker", 89: "tanker", 60: "passenger", 40: "passenger",
             30: "fishing", 52: "tug", 37: "pleasure", 36: "pleasure", 35: "military", 51: "service",
             90: "other", 0: "unknown", None: "unknown"}
    assert {k: sea.ship_class(k) for k in cases} == cases


def obs_table(feats, sweep_ts=T0):
    return ow.to_table(ow.to_records(feats, sweep_ts))


def test_public_tracks_only_republishable_feeds():
    obs = obs_table([
        feat(1, 60.0, 5.0, "barentswatch", sog=10.0),
        feat(2, 60.5, 5.5, "aishub"),
        feat(3, 61.0, 6.0, "udp"),
        feat(4, 61.5, 6.5, "station:ed25519:abc", sog=0.2, type_=80),
        feat(5, 62.0, 7.0, "digitraffic", sog=None, type_=None),
    ])
    t = sea.public_tracks(obs, ow.redistributable)
    assert t.schema == TRACKS_SEA
    rows = {r["entity_id"]: r for r in t.to_pylist()}
    assert set(rows) == {"1", "4", "5"}
    assert rows["1"]["speed_mps"] == pytest.approx(5.14444, rel=1e-4) and rows["1"]["sog_kn"] == 10.0
    assert rows["1"]["moving"] and not rows["4"]["moving"] and not rows["5"]["moving"]
    assert rows["4"]["ship_class"] == "tanker" and rows["5"]["ship_class"] == "unknown"
    assert rows["1"]["feed"] == "barentswatch" and rows["1"]["mode"] == "sea"
    assert rows["1"]["ts"] == dt.datetime(2026, 12, 10, 10, 5, tzinfo=dt.timezone.utc)


def test_sweep_grid_counts_all_usable_feeds():
    obs = obs_table([
        feat(1, 60.0, 5.0, "barentswatch", type_=70),
        feat(2, 60.0, 5.0001, "aishub", type_=84, sog=0.0),
        feat(3, 60.0, 5.0002, "udp", type_=60),
        feat(4, 10.0, 100.0, "aishub", type_=30),
    ])
    g = sea.sweep_grid(obs)
    assert g.schema == sea.SWEEP_GRID
    assert sum(g.column("vessels").to_pylist()) == 4
    big = max(g.to_pylist(), key=lambda r: r["vessels"])
    assert (big["vessels"], big["moving"], big["cargo"], big["tanker"], big["passenger"]) == (3, 2, 1, 1, 1)
    assert big["bucket_ts"] == dt.datetime(2026, 12, 10, 10, 0, tzinfo=dt.timezone.utc)


def test_day_grid_averages_repeat_sweeps():
    a = sea.sweep_grid(obs_table([feat(1, 60, 5, "aishub"), feat(2, 60, 5.0001, "aishub", type_=80)]))
    b = sea.sweep_grid(obs_table([feat(1, 60, 5, "aishub")], sweep_ts=T0 + 15 * 60))   # same bucket
    c = sea.sweep_grid(obs_table([feat(1, 60, 5, "aishub")], sweep_ts=T0 + 30 * 60))   # next bucket
    g = sea.day_grid(pa.concat_tables([a, b, c]))
    assert g.schema == GRID_SEA
    rows = sorted(g.to_pylist(), key=lambda r: r["ts"])
    assert len(rows) == 2
    # 2 vessels then 1 in the same bucket: 1.5 vessels on average = 45 vessel-minutes
    assert rows[0]["entity_minutes"] == 45 and rows[0]["large_minutes"] == 45
    assert rows[0]["tanker_minutes"] == 15 and rows[0]["entities"] == 2
    assert rows[1]["entity_minutes"] == 30
    # rollup keeps the extra sea columns
    r = grid.rollup(g, 2, 60)
    assert r.schema == GRID_SEA and sum(r.column("tanker_minutes").to_pylist()) == 15


def test_day_coverage_and_export():
    obs = obs_table([feat(1, 60, 5, "aishub"), feat(2, 10, 100, "barentswatch")])
    g = sea.day_grid(sea.sweep_grid(obs))
    cov = sea.day_coverage(g, dt.date(2026, 12, 10))
    assert cov.num_rows == 2 and set(cov.column("res").to_pylist()) == {3}
    web = frames.export_sea(g, cov, dt.date(2026, 12, 10), "credit")
    assert web["mode"] == "sea" and web["license"] == "credit"
    assert web["summary"]["vessels_mean"] == 2.0 and web["summary"]["cargo_mean"] == 2.0
    assert len(web["frames"]) == 1 and sum(web["frames"][0]["a"]) == 20  # x10 scale
    assert len(web["coverage"]) == 2


def test_sea_day_end_to_end(tmp_path):
    chunks = tmp_path / "chunks"
    chunks.mkdir()
    for i, minute in enumerate((7, 37)):
        ts = int(dt.datetime(2026, 12, 10, 10, minute, tzinfo=dt.timezone.utc).timestamp())
        # vessel 1's report at 10:05 shows up in both sweeps (a late sweep), so it must be deduped
        obs = obs_table([feat(1, 60, 5, "barentswatch"), feat(2 + i, 61, 6, "aishub"),
                         feat(9, 62, 7, "station:ed25519:abc", seen=f"2026-12-10T10:{minute - 1:02d}:00Z")], ts)
        stem = chunks / f"sea-2026-12-10T10{minute:02d}"
        pq.write_table(sea.public_tracks(obs, ow.redistributable), f"{stem}-tracks-open.parquet")
        pq.write_table(sea.sweep_grid(obs), f"{stem}-grid.parquet")
        (chunks / f"{stem.name}-run.json").write_text(json.dumps({
            "sweep_ts": f"2026-12-10T10:{minute:02d}:00Z", "vessels": 3, "left_out_aisstream": 1,
            "by_feed": {"barentswatch": 1, "aishub": 1, "station": 1},
            "attribution": {"barentswatch": "Open Waters AIS (https://openwaters.io/ais/). BW credit.",
                            "station": "Open Waters AIS (https://openwaters.io/ais/)"}}))
    out = tmp_path / "out"
    args = type("A", (), {"date": dt.date(2026, 12, 10), "chunks": str(chunks), "out": str(out)})
    st = cli.sea_day(args)
    assert st["sweeps"] == 2 and len(st["buckets_missing"]) == 46
    assert st["public_rows"] == 3 and st["public_vessels"] == 2  # vessel 1 once, vessel 9 twice
    assert st["attribution"].startswith("Open Waters AIS") and "BW credit." in st["attribution"]
    assert "aishub" not in pq.read_table(out / "tracks/sea/2026-12-10.parquet").column("feed").to_pylist()
    for layer in ("grid", "coverage"):
        assert os.path.exists(out / f"{layer}/sea/2026-12-10.parquet")
    web = json.loads((out / "web/sea/2026-12-10.json").read_text())
    assert web["summary"]["vessels_mean"] == 3.0


def test_attribution_line():
    base = "Open Waters AIS (https://openwaters.io/ais/)"
    line = cli.sea_attribution([{"attribution": {
        "aishub": f"{base}. AISHub (https://www.aishub.net)", "udp": base, "mmsi": base, "station": base,
        "digitraffic": f"{base}. Source: Fintraffic / digitraffic.fi, license CC 4.0 BY"}}])
    assert line == (f"{base}. AISHub (https://www.aishub.net). Source: Fintraffic / digitraffic.fi, "
                    "license CC 4.0 BY. Volunteer receivers, ODbL 1.0.")
