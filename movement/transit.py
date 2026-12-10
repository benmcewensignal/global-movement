"""Transit layer: sweeps of GTFS Realtime vehicle positions -> the shared spine.

Like sea, each half-hourly sweep writes public tracks (only feeds with an open
licence) and per-cell counts (every usable feed), and a daily job merges them.
Vehicle kind comes from the GTFS route_type of the vehicle's route.
"""

from __future__ import annotations

import datetime as dt

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
from h3.api import basic_int as h3i

from movement.grid import COVERAGE_RES, GRID_RES, h3_cells
from movement.schema import COVERAGE, GRID, TRACKS_BASE

BUCKET_MIN = 30
MOVING_MPS = 0.5
KINDS = ("rail", "metro", "tram", "bus", "ferry")

TRACKS_TRANSIT = pa.schema(TRACKS_BASE + [
    pa.field("feed", pa.dictionary(pa.int16(), pa.string())),
    pa.field("kind", pa.dictionary(pa.int8(), pa.string())),  # rail, metro, tram, bus, ferry, other, unknown
    pa.field("route_type", pa.int16()),
    pa.field("route_id", pa.dictionary(pa.int32(), pa.string())),
    pa.field("trip_id", pa.dictionary(pa.int32(), pa.string())),
    pa.field("label", pa.dictionary(pa.int32(), pa.string())),
])

# bus_speed_*: buses under way (at least 0.5 m/s) only, a street-congestion signal: mean moving
# bus speed = bus_speed_sum_mps / bus_speed_minutes.
GRID_TRANSIT = pa.schema(list(GRID) + [pa.field(f"{k}_minutes", pa.int32()) for k in KINDS] + [
    pa.field("bus_speed_sum_mps", pa.float64()),
    pa.field("bus_speed_minutes", pa.int32()),
])

SWEEP_GRID = pa.schema([
    pa.field("sweep_ts", pa.timestamp("s", tz="UTC"), nullable=False),
    pa.field("bucket_ts", pa.timestamp("s", tz="UTC"), nullable=False),
    pa.field("res", pa.int8(), nullable=False),
    pa.field("cell", pa.uint64(), nullable=False),
    pa.field("vehicles", pa.int32(), nullable=False),
    pa.field("moving", pa.int32(), nullable=False),
    *[pa.field(k, pa.int32(), nullable=False) for k in KINDS],
    pa.field("speed_sum_mps", pa.float64()),
    pa.field("speed_n", pa.int32()),
    pa.field("bus_speed_sum_mps", pa.float64()),
    pa.field("bus_moving_n", pa.int32()),
])


def kind(route_type) -> str:
    """GTFS route_type, basic or extended, -> a coarse kind."""
    if route_type is None:
        return "unknown"
    t = int(route_type)
    if t == 2 or 100 <= t <= 117:
        return "rail"
    if t in (1, 12) or 400 <= t <= 405:
        return "metro"
    if t in (0, 5) or 900 <= t <= 906:
        return "tram"
    if t in (3, 11) or 200 <= t <= 209 or 700 <= t <= 716 or t == 800:
        return "bus"
    if t == 4 or t == 1000 or t == 1200:
        return "ferry"
    return "other"


def feed_default(feed: dict | None, entry: dict | None, share: float = 0.9):
    """route_type to assume when a vehicle's route can't be matched: the feed's
    stated default (a rail-only feed, say), else the timetable's dominant kind
    when at least `share` of its routes are of that kind."""
    if feed and feed.get("default_route_type") is not None:
        return feed["default_route_type"]
    types = list(((entry or {}).get("routes") or {}).values())
    if not types:
        return None
    kinds: dict[str, list] = {}
    for t in types:
        kinds.setdefault(kind(t), []).append(t)
    top, members = max(kinds.items(), key=lambda kv: len(kv[1]))
    if top in ("unknown", "other") or len(members) < share * len(types):
        return None
    return max(set(members), key=members.count)


def route_types(obs: pa.Table, routes: dict, feeds: dict) -> list:
    """route_type for each observation: the timetable's route, else the trip's
    route, else the feed's default (see feed_default), else None."""
    out = []
    defaults: dict[str, object] = {}
    for feed, rid, tid in zip(obs.column("feed").to_pylist(), obs.column("route_id").to_pylist(),
                              obs.column("trip_id").to_pylist()):
        m = routes.get(feed) or {}
        rt = None
        if rid is not None:
            rt = (m.get("routes") or {}).get(rid)
        if rt is None and tid is not None:
            r2 = (m.get("trips") or {}).get(tid)
            if r2 is not None:
                rt = (m.get("routes") or {}).get(r2)
        if rt is None:
            if feed not in defaults:
                defaults[feed] = feed_default(feeds.get(feed), m)
            rt = defaults[feed]
        out.append(rt)
    return out


def place_at_stops(obs: pa.Table, routes: dict) -> pa.Table:
    """Give stop-only vehicles their stop's coordinates from the timetable,
    flag them (at_stop), and drop any that cannot be placed."""
    lat = obs.column("lat").to_pylist()
    lon = obs.column("lon").to_pylist()
    at_stop = [False] * obs.num_rows
    for i, (feed, stop) in enumerate(zip(obs.column("feed").to_pylist(), obs.column("stop_id").to_pylist())):
        if lat[i] is None and stop is not None:
            xy = ((routes.get(feed) or {}).get("stops") or {}).get(stop)
            if xy:
                lat[i], lon[i], at_stop[i] = xy[0], xy[1], True
    out = obs.set_column(obs.schema.get_field_index("lat"), "lat", pa.array(lat, pa.float32()))
    out = out.set_column(out.schema.get_field_index("lon"), "lon", pa.array(lon, pa.float32()))
    out = out.append_column("at_stop", pa.array(at_stop))
    return out.filter(pc.is_valid(out.column("lat")))


def _dict(values, index=pa.int32()) -> pa.DictionaryArray:
    return pa.array(values, pa.string()).dictionary_encode().cast(pa.dictionary(index, pa.string()))


def _q(sql: str, **tables) -> pa.Table:
    con = duckdb.connect()
    try:
        con.execute("SET TimeZone='UTC'")
        for k, v in tables.items():
            con.register(k, v)
        return con.sql(sql).to_arrow_table()
    finally:
        con.close()


def obs_to_tracks(obs: pa.Table, rtypes: list) -> pa.Table:
    n = obs.num_rows
    speed = obs.column("speed_mps").to_numpy(zero_copy_only=False).astype(np.float64)
    ent = [f"{f}/{v}" for f, v in zip(obs.column("feed").to_pylist(), obs.column("vehicle_id").to_pylist())]
    cols = {
        "ts": pa.array((obs.column("ts").cast(pa.int64()).to_numpy() // 60) * 60, pa.int64())
        .cast(pa.timestamp("s", tz="UTC")),
        "mode": pa.DictionaryArray.from_arrays(pa.array(np.zeros(n, np.int8)), pa.array(["transit"])),
        "entity_id": _dict(ent),
        "lat": obs.column("lat"),
        "lon": obs.column("lon"),
        "speed_mps": obs.column("speed_mps"),
        "heading_deg": obs.column("bearing"),
        "moving": pa.array(np.where(np.isnan(speed), False, speed >= MOVING_MPS)),
        "interpolated": obs.column("at_stop") if "at_stop" in obs.column_names else pa.array(np.zeros(n, bool)),
        "source": pa.DictionaryArray.from_arrays(pa.array(np.zeros(n, np.int8)), pa.array(["gtfs-rt"])),
        "feed": _dict(obs.column("feed").to_pylist(), pa.int16()),
        "kind": _dict([kind(t) for t in rtypes], pa.int8()),
        "route_type": pa.array(rtypes, pa.int16()),
        "route_id": _dict(obs.column("route_id").to_pylist()),
        "trip_id": _dict(obs.column("trip_id").to_pylist()),
        "label": _dict(obs.column("label").to_pylist()),
    }
    return pa.table(cols, schema=TRACKS_TRANSIT)


def public_tracks(obs: pa.Table, routes: dict, feeds: dict) -> pa.Table:
    keep = pa.array([(feeds.get(f) or {}).get("licence") == "open" for f in obs.column("feed").to_pylist()],
                    pa.bool_())
    o = obs.filter(keep)
    return obs_to_tracks(o, route_types(o, routes, feeds))


def sweep_grid(obs: pa.Table, routes: dict, feeds: dict, res: int = GRID_RES,
               bucket_min: int = BUCKET_MIN) -> pa.Table:
    usable = pa.array([(feeds.get(f) or {}).get("licence") in ("open", "counts")
                       for f in obs.column("feed").to_pylist()], pa.bool_())
    o = obs.filter(usable)
    if o.num_rows == 0:
        return SWEEP_GRID.empty_table()
    kinds = [kind(t) for t in route_types(o, routes, feeds)]
    t = pa.table({
        "sweep_ts": o.column("sweep_ts"),
        "cell": pa.array(h3_cells(o.column("lat").to_numpy(), o.column("lon").to_numpy(), res)),
        "speed": o.column("speed_mps"),
        "k": pa.array(kinds),
    })
    per_kind = ",\n".join(f"count(*) FILTER (WHERE k = '{k}')::INTEGER AS {k}" for k in KINDS)
    out = _q(f"""
        SELECT sweep_ts, time_bucket(INTERVAL '{int(bucket_min)} minutes', sweep_ts) AS bucket_ts,
               {int(res)}::TINYINT AS res, cell,
               count(*)::INTEGER AS vehicles,
               count(*) FILTER (WHERE speed >= {MOVING_MPS})::INTEGER AS moving,
               {per_kind},
               sum(speed)::DOUBLE AS speed_sum_mps, count(speed)::INTEGER AS speed_n,
               sum(speed) FILTER (WHERE k = 'bus' AND speed >= {MOVING_MPS})::DOUBLE AS bus_speed_sum_mps,
               count(*) FILTER (WHERE k = 'bus' AND speed >= {MOVING_MPS})::INTEGER AS bus_moving_n
        FROM t GROUP BY ALL ORDER BY cell
    """, t=t)
    return out.cast(SWEEP_GRID)


def day_grid(chunks: pa.Table, bucket_min: int = BUCKET_MIN) -> pa.Table:
    """Each vehicle seen in a sweep counts as present for its bucket; buckets
    swept more than once are averaged."""
    b = int(bucket_min)
    per_kind = ",\n".join(
        f"round(sum({k}) * {b} / any_value(n.sweeps))::INTEGER AS {k}_minutes" for k in KINDS)
    out = _q(f"""
        WITH n AS (SELECT bucket_ts, count(DISTINCT sweep_ts) AS sweeps FROM c GROUP BY bucket_ts)
        SELECT c.bucket_ts AS ts, {b}::SMALLINT AS bucket_min, any_value(c.res)::TINYINT AS res,
               c.cell, 'transit' AS mode,
               round(sum(vehicles) * {b} / any_value(n.sweeps))::INTEGER AS entity_minutes,
               round(sum(moving) * {b} / any_value(n.sweeps))::INTEGER AS moving_minutes,
               round(sum(rail) * {b} / any_value(n.sweeps))::INTEGER AS large_minutes,
               sum(speed_sum_mps) * {b} / any_value(n.sweeps) AS speed_sum_mps,
               round(sum(speed_n) * {b} / any_value(n.sweeps))::INTEGER AS speed_minutes,
               max(vehicles)::INTEGER AS entities,
               {per_kind},
               sum(bus_speed_sum_mps) * {b} / any_value(n.sweeps) AS bus_speed_sum_mps,
               round(sum(bus_moving_n) * {b} / any_value(n.sweeps))::INTEGER AS bus_speed_minutes
        FROM c JOIN n USING (bucket_ts)
        GROUP BY c.bucket_ts, c.cell
        ORDER BY ts, cell
    """, c=chunks)
    return out.cast(GRID_TRANSIT)


def day_coverage(grid: pa.Table, day: dt.date, res: int = COVERAGE_RES) -> pa.Table:
    if grid.num_rows == 0:
        return COVERAGE.empty_table()
    cells = grid.column("cell").to_numpy()
    uniq, inv = np.unique(cells, return_inverse=True)
    parents = np.fromiter((h3i.cell_to_parent(int(c), res) for c in uniq), dtype=np.uint64, count=len(uniq))
    g = grid.set_column(grid.schema.get_field_index("cell"), "cell", pa.array(parents[inv]))
    out = _q(f"""
        SELECT DATE '{day.isoformat()}' AS date, {int(res)}::TINYINT AS res, cell, 'transit' AS mode,
               sum(entity_minutes)::INTEGER AS entity_minutes, max(entities)::INTEGER AS entities,
               min(ts) AS first_ts, max(ts) AS last_ts
        FROM g GROUP BY cell ORDER BY cell
    """, g=g)
    return out.cast(COVERAGE)


def kind_counts(obs: pa.Table, routes: dict, feeds: dict) -> dict:
    kinds = [kind(t) for t in route_types(obs, routes, feeds)]
    vals, counts = np.unique(np.array(kinds, dtype=object), return_counts=True) if kinds else ([], [])
    return {str(k): int(c) for k, c in sorted(zip(vals, counts), key=lambda kv: -kv[1])}


def unique_vehicles(t: pa.Table) -> int:
    return int(pc.count_distinct(t.column("entity_id").cast(pa.string())).as_py()) if t.num_rows else 0
