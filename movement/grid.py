"""Flow-cell layer and coverage.

tracks -> grid:      sums per H3 cell per time bucket (any mode)
grid   -> rollup:    coarser cells and longer buckets, by addition
tracks -> coverage:  cells where the sensors saw anything that day

Mean concurrent entities in a cell = entity_minutes / bucket_min.
"""

from __future__ import annotations

import datetime as dt

import duckdb
import numpy as np
import pyarrow as pa
from h3.api import basic_int as h3i

from movement.schema import COVERAGE, GRID, LARGE_AIR_CATEGORIES

GRID_RES = 4  # ~1,770 km2 cells, ~22 km edge
GRID_BUCKET_MIN = 5
COVERAGE_RES = 3  # ~12,400 km2 cells


def h3_cells(lat: np.ndarray, lon: np.ndarray, res: int) -> np.ndarray:
    return np.fromiter(
        (h3i.latlng_to_cell(a, b, res) for a, b in zip(lat.tolist(), lon.tolist())),
        dtype=np.uint64, count=len(lat),
    )


def _query(sql: str, **tables: pa.Table) -> pa.Table:
    con = duckdb.connect()
    try:
        con.execute("SET TimeZone='UTC'")
        for name, table in tables.items():
            con.register(name, table)
        return con.sql(sql).to_arrow_table()
    finally:
        con.close()


def _with_cells(tracks: pa.Table, res: int, columns: list[str]) -> pa.Table:
    t = tracks.select([c for c in columns if c in tracks.column_names])
    lat = t.column("lat").to_numpy()
    lon = t.column("lon").to_numpy()
    return t.append_column(pa.field("cell", pa.uint64()), pa.array(h3_cells(lat, lon, res)))


def grid_from_tracks(tracks: pa.Table, res: int = GRID_RES, bucket_min: int = GRID_BUCKET_MIN) -> pa.Table:
    t = _with_cells(
        tracks, res, ["ts", "mode", "entity_id", "lat", "lon", "speed_mps", "moving", "category"]
    )
    if "category" in t.column_names:
        cats = ", ".join(f"'{c}'" for c in LARGE_AIR_CATEGORIES)
        large = f"count(*) FILTER (WHERE category::VARCHAR IN ({cats}) AND moving)"
    else:
        large = "NULL"
    sql = f"""
        SELECT time_bucket(INTERVAL '{int(bucket_min)} minutes', ts) AS ts,
               {int(bucket_min)}::SMALLINT AS bucket_min,
               {int(res)}::TINYINT AS res,
               cell,
               mode::VARCHAR AS mode,
               count(*)::INTEGER AS entity_minutes,
               count(*) FILTER (WHERE moving)::INTEGER AS moving_minutes,
               {large}::INTEGER AS large_minutes,
               sum(speed_mps)::DOUBLE AS speed_sum_mps,
               count(speed_mps)::INTEGER AS speed_minutes,
               count(DISTINCT entity_id)::INTEGER AS entities
        FROM t
        GROUP BY ALL
        ORDER BY ts, cell
    """
    return _query(sql, t=t).cast(GRID)


def rollup(grid: pa.Table, res: int, bucket_min: int) -> pa.Table:
    """Sum a grid up to a coarser resolution and/or longer bucket. Distinct
    entity counts are not additive, so they become null."""
    have_res = set(grid.column("res").to_pylist())
    have_bucket = set(grid.column("bucket_min").to_pylist())
    if any(r < res for r in have_res):
        raise ValueError("rollup can only go to a coarser resolution")
    if any(bucket_min % b for b in have_bucket):
        raise ValueError("bucket_min must be a multiple of the source buckets")
    cells = grid.column("cell").to_numpy()
    uniq, inv = np.unique(cells, return_inverse=True)
    parents = np.fromiter((h3i.cell_to_parent(int(c), res) for c in uniq), dtype=np.uint64, count=len(uniq))
    g = grid.set_column(grid.schema.get_field_index("cell"), "cell", pa.array(parents[inv]))
    keys = {"ts", "bucket_min", "res", "cell", "mode", "entities"}
    sums = ",\n               ".join(
        f"sum({f.name})::{'DOUBLE' if pa.types.is_floating(f.type) else 'BIGINT'} AS {f.name}"
        for f in grid.schema if f.name not in keys
    )
    sql = f"""
        SELECT time_bucket(INTERVAL '{int(bucket_min)} minutes', ts) AS ts,
               {int(bucket_min)}::SMALLINT AS bucket_min,
               {int(res)}::TINYINT AS res,
               cell, mode,
               {sums},
               NULL::INTEGER AS entities
        FROM g
        GROUP BY ALL
        ORDER BY ts, cell
    """
    return _query(sql, g=g).select(grid.schema.names).cast(grid.schema)


def coverage_from_tracks(tracks: pa.Table, day: dt.date, res: int = COVERAGE_RES) -> pa.Table:
    t = _with_cells(tracks, res, ["ts", "mode", "entity_id", "lat", "lon", "interpolated"])
    sql = f"""
        SELECT DATE '{day.isoformat()}' AS date,
               {int(res)}::TINYINT AS res,
               cell,
               mode::VARCHAR AS mode,
               count(*)::INTEGER AS entity_minutes,
               count(DISTINCT entity_id)::INTEGER AS entities,
               min(ts) AS first_ts,
               max(ts) AS last_ts
        FROM t
        WHERE NOT interpolated  -- only cells with real observations
        GROUP BY ALL
        ORDER BY cell
    """
    return _query(sql, t=t).cast(COVERAGE)
