"""Sea layer: sweeps of last known vessel positions -> the shared spine.

Each sweep (every 30 minutes) produces two public chunks:
  * tracks: one row per vessel, only from feeds whose positions may be
    republished (see adapters/openwaters_ais.REDISTRIBUTABLE);
  * grid: counts per H3 cell for the sweep's 30-minute bucket, from every
    usable feed, AISHub included, since its terms allow derived statistics.
No position from a restricted feed is ever written to a public file.

Once a day the chunks are merged into the same layers as air: tracks, grid
(GRID_SEA, mean concurrent vessels = entity_minutes / bucket_min), coverage
and map frames.
"""

from __future__ import annotations

import datetime as dt

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
from h3.api import basic_int as h3i

from movement.grid import COVERAGE_RES, GRID_RES, h3_cells
from movement.schema import COVERAGE, GRID_SEA, KNOT_TO_MPS, TRACKS_SEA

BUCKET_MIN = 30
MOVING_KN = 0.5

SWEEP_GRID = pa.schema([
    pa.field("sweep_ts", pa.timestamp("s", tz="UTC"), nullable=False),
    pa.field("bucket_ts", pa.timestamp("s", tz="UTC"), nullable=False),
    pa.field("res", pa.int8(), nullable=False),
    pa.field("cell", pa.uint64(), nullable=False),
    pa.field("vessels", pa.int32(), nullable=False),
    pa.field("moving", pa.int32(), nullable=False),
    pa.field("cargo", pa.int32(), nullable=False),
    pa.field("tanker", pa.int32(), nullable=False),
    pa.field("passenger", pa.int32(), nullable=False),
    pa.field("fishing", pa.int32(), nullable=False),
    pa.field("speed_sum_mps", pa.float64()),
    pa.field("speed_n", pa.int32()),
])


def ship_class(code) -> str:
    """AIS ship and cargo type code -> a coarse class."""
    if code is None:
        return "unknown"
    c = int(code)
    if 70 <= c <= 79:
        return "cargo"
    if 80 <= c <= 89:
        return "tanker"
    if 60 <= c <= 69 or 40 <= c <= 49:
        return "passenger"  # 40s are high-speed craft, mostly ferries
    if c == 30:
        return "fishing"
    if c in (31, 32, 52):
        return "tug"
    if c in (36, 37):
        return "pleasure"
    if c == 35:
        return "military"
    if c in (33, 34, 50, 51, 53, 54, 55, 58, 59):
        return "service"
    if 90 <= c <= 99 or 20 <= c <= 29:
        return "other"
    return "unknown"


def _q(sql: str, **tables) -> pa.Table:
    con = duckdb.connect()
    try:
        con.execute("SET TimeZone='UTC'")
        for k, v in tables.items():
            con.register(k, v)
        return con.sql(sql).to_arrow_table()
    finally:
        con.close()


def _dict(values: list, index=pa.int32()) -> pa.DictionaryArray:
    return pa.array(values, pa.string()).dictionary_encode().cast(pa.dictionary(index, pa.string()))


def vessels_only(obs: pa.Table) -> pa.Table:
    return obs.filter(pc.equal(pc.fill_null(obs.column("kind"), "vessel"), "vessel"))


def obs_to_tracks(obs: pa.Table) -> pa.Table:
    """Sweep observations -> TRACKS_SEA rows (time = minute of the report)."""
    v = vessels_only(obs)
    n = v.num_rows
    seen = v.column("seen").cast(pa.int64()).to_numpy()
    sog = v.column("sog_kn").to_numpy(zero_copy_only=False).astype(np.float64)
    speed = (sog * KNOT_TO_MPS).astype(np.float32)
    types = v.column("ship_type").to_pylist()
    cols = {
        "ts": pa.array((seen // 60) * 60, pa.int64()).cast(pa.timestamp("s", tz="UTC")),
        "mode": pa.DictionaryArray.from_arrays(pa.array(np.zeros(n, np.int8)), pa.array(["sea"])),
        "entity_id": _dict([str(m) for m in v.column("mmsi").to_pylist()]),
        "lat": v.column("lat"),
        "lon": v.column("lon"),
        "speed_mps": pa.array(speed, mask=np.isnan(speed)),
        "heading_deg": v.column("cog"),
        "moving": pa.array(np.nan_to_num(sog, nan=0.0) >= MOVING_KN),
        "interpolated": pa.array(np.zeros(n, bool)),
        "source": pa.DictionaryArray.from_arrays(pa.array(np.zeros(n, np.int8)), pa.array(["openwaters"])),
        "sog_kn": v.column("sog_kn"),
        "true_heading": v.column("true_heading"),
        "nav_status": v.column("nav_status"),
        "ship_type": v.column("ship_type"),
        "ship_class": _dict([ship_class(t) for t in types], pa.int8()),
        "vessel_name": _dict(v.column("name").to_pylist()),
        "callsign": _dict(v.column("callsign").to_pylist()),
        "imo": v.column("imo"),
        "length_m": v.column("length_m"),
        "draught_m": v.column("draught_m"),
        "destination": _dict(v.column("destination").to_pylist()),
        "flag": _dict(v.column("flag").to_pylist(), pa.int16()),
        "feed": _dict(v.column("source").to_pylist(), pa.int16()),
    }
    return pa.table(cols, schema=TRACKS_SEA)


def public_tracks(obs: pa.Table, redistributable) -> pa.Table:
    """Tracks from feeds whose positions may be republished, nothing else."""
    keep = pa.array([redistributable(s) for s in obs.column("source").to_pylist()], pa.bool_())
    return obs_to_tracks(obs.filter(keep))


def sweep_grid(obs: pa.Table, res: int = GRID_RES, bucket_min: int = BUCKET_MIN) -> pa.Table:
    """Counts per H3 cell for one sweep, from every usable feed."""
    v = vessels_only(obs)
    if v.num_rows == 0:
        return SWEEP_GRID.empty_table()
    cells = h3_cells(v.column("lat").to_numpy(), v.column("lon").to_numpy(), res)
    cls = [ship_class(t) for t in v.column("ship_type").to_pylist()]
    t = pa.table({
        "sweep_ts": v.column("sweep_ts"),
        "cell": pa.array(cells),
        "sog": v.column("sog_kn"),
        "cls": pa.array(cls),
    })
    out = _q(f"""
        SELECT sweep_ts,
               time_bucket(INTERVAL '{int(bucket_min)} minutes', sweep_ts) AS bucket_ts,
               {int(res)}::TINYINT AS res, cell,
               count(*)::INTEGER AS vessels,
               count(*) FILTER (WHERE coalesce(sog, 0) >= {MOVING_KN})::INTEGER AS moving,
               count(*) FILTER (WHERE cls = 'cargo')::INTEGER AS cargo,
               count(*) FILTER (WHERE cls = 'tanker')::INTEGER AS tanker,
               count(*) FILTER (WHERE cls = 'passenger')::INTEGER AS passenger,
               count(*) FILTER (WHERE cls = 'fishing')::INTEGER AS fishing,
               sum(sog * {KNOT_TO_MPS})::DOUBLE AS speed_sum_mps,
               count(sog)::INTEGER AS speed_n
        FROM t GROUP BY ALL ORDER BY cell
    """, t=t)
    return out.cast(SWEEP_GRID)


def day_grid(chunks: pa.Table, bucket_min: int = BUCKET_MIN) -> pa.Table:
    """Merge a day's sweep grids into GRID_SEA. Each vessel seen in a sweep
    counts as present for the bucket; buckets swept more than once are
    averaged, so mean concurrent vessels = entity_minutes / bucket_min."""
    out = _q(f"""
        WITH n AS (SELECT bucket_ts, count(DISTINCT sweep_ts) AS sweeps FROM c GROUP BY bucket_ts)
        SELECT c.bucket_ts AS ts, {int(bucket_min)}::SMALLINT AS bucket_min, any_value(c.res)::TINYINT AS res,
               c.cell, 'sea' AS mode,
               round(sum(vessels) * {int(bucket_min)} / any_value(n.sweeps))::INTEGER AS entity_minutes,
               round(sum(moving) * {int(bucket_min)} / any_value(n.sweeps))::INTEGER AS moving_minutes,
               round(sum(cargo + tanker) * {int(bucket_min)} / any_value(n.sweeps))::INTEGER AS large_minutes,
               sum(speed_sum_mps) * {int(bucket_min)} / any_value(n.sweeps) AS speed_sum_mps,
               round(sum(speed_n) * {int(bucket_min)} / any_value(n.sweeps))::INTEGER AS speed_minutes,
               max(vessels)::INTEGER AS entities,
               round(sum(cargo) * {int(bucket_min)} / any_value(n.sweeps))::INTEGER AS cargo_minutes,
               round(sum(tanker) * {int(bucket_min)} / any_value(n.sweeps))::INTEGER AS tanker_minutes,
               round(sum(passenger) * {int(bucket_min)} / any_value(n.sweeps))::INTEGER AS passenger_minutes,
               round(sum(fishing) * {int(bucket_min)} / any_value(n.sweeps))::INTEGER AS fishing_minutes
        FROM c JOIN n USING (bucket_ts)
        GROUP BY c.bucket_ts, c.cell
        ORDER BY ts, cell
    """, c=chunks)
    return out.cast(GRID_SEA)


def day_coverage(grid: pa.Table, day: dt.date, res: int = COVERAGE_RES) -> pa.Table:
    """Cells where any vessel was heard. For sea, `entities` is the peak number
    of vessels in the cell in any one sweep (distinct counts aren't kept)."""
    if grid.num_rows == 0:
        return COVERAGE.empty_table()
    cells = grid.column("cell").to_numpy()
    uniq, inv = np.unique(cells, return_inverse=True)
    parents = np.fromiter((h3i.cell_to_parent(int(c), res) for c in uniq), dtype=np.uint64, count=len(uniq))
    g = grid.set_column(grid.schema.get_field_index("cell"), "cell", pa.array(parents[inv]))
    out = _q(f"""
        SELECT DATE '{day.isoformat()}' AS date, {int(res)}::TINYINT AS res, cell, 'sea' AS mode,
               sum(entity_minutes)::INTEGER AS entity_minutes, max(entities)::INTEGER AS entities,
               min(ts) AS first_ts, max(ts) AS last_ts
        FROM g GROUP BY cell ORDER BY cell
    """, g=g)
    return out.cast(COVERAGE)
