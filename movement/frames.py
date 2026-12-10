"""Compact web export for the map: one JSON per mode per day.

Cells are rolled up from the grid to a coarse resolution and longer buckets
so a whole day loads quickly on a phone. Boundaries are precomputed, so the
page needs no H3 library.
"""

from __future__ import annotations

import datetime as dt

import duckdb
import numpy as np
import pyarrow as pa
from h3.api import basic_int as h3i

from movement.grid import rollup

EARTH_KM2 = 510_065_622
WEB_RES = 2  # ~86,700 km2 cells
WEB_BUCKET_MIN = 30


def _q(sql: str, **tables) -> pa.Table:
    con = duckdb.connect()
    try:
        con.execute("SET TimeZone='UTC'")
        for k, v in tables.items():
            con.register(k, v)
        return con.sql(sql).to_arrow_table()
    finally:
        con.close()


def summary(tracks: pa.Table, coverage: pa.Table) -> tuple[dict, dict]:
    t = tracks.select([c for c in ("ts", "entity_id", "moving", "category", "db_flags", "interpolated")
                       if c in tracks.column_names])
    per_min = _q("""
        SELECT ts,
               count(*) FILTER (WHERE moving) AS airborne,
               count(*) FILTER (WHERE moving AND category::VARCHAR IN ('A3','A4','A5')) AS large
        FROM t GROUP BY ts ORDER BY ts
    """, t=t)
    totals = _q("""
        SELECT count(DISTINCT entity_id) AS tracked,
               count(DISTINCT entity_id) FILTER (WHERE moving) AS flew,
               count(DISTINCT entity_id) FILTER (WHERE (db_flags & 1) = 1) AS military,
               avg(interpolated::INT) AS interpolated_share
        FROM t
    """, t=t).to_pylist()[0]
    airborne = per_min.column("airborne").to_numpy()
    large = per_min.column("large").to_numpy()
    minutes = [ts.strftime("%H:%M") for ts in per_min.column("ts").to_pylist()]
    i_peak = int(np.argmax(airborne))
    i_low = int(np.argmin(airborne))
    cov_cells = coverage.column("cell").to_numpy()
    cov_km2 = float(sum(h3i.cell_area(int(c), unit="km^2") for c in cov_cells))
    s = {
        "aircraft_tracked": int(totals["tracked"]),
        "aircraft_flew": int(totals["flew"]),
        "military_tracked": int(totals["military"]),
        "airborne_peak": int(airborne[i_peak]),
        "airborne_peak_utc": minutes[i_peak],
        "airborne_low": int(airborne[i_low]),
        "airborne_low_utc": minutes[i_low],
        "airborne_mean": round(float(airborne.mean()), 1),
        "large_peak": int(large.max()),
        "large_share_of_airborne": round(float(large.sum() / max(airborne.sum(), 1)), 3),
        "interpolated_share": round(float(totals["interpolated_share"]), 4),
        "coverage_cells_res3": int(len(cov_cells)),
        "coverage_km2": round(cov_km2),
        "coverage_share_of_earth": round(cov_km2 / EARTH_KM2, 3),
    }
    series = {"minute": minutes, "airborne": airborne.tolist(), "large": large.tolist()}
    return s, series


def _boundary(cell: int) -> list[float]:
    out = []
    for lat, lng in h3i.cell_to_boundary(cell):
        out += [round(lng, 2), round(lat, 2)]
    return out


def export(
    tracks: pa.Table,
    grid_table: pa.Table,
    coverage: pa.Table,
    day: dt.date,
    source: str,
    res: int = WEB_RES,
    bucket_min: int = WEB_BUCKET_MIN,
) -> dict:
    s, series = summary(tracks, coverage)
    g = rollup(grid_table, res, bucket_min)

    cov_parents = {h3i.cell_to_parent(int(c), res) for c in coverage.column("cell").to_numpy()}
    act_cells = set(int(c) for c in np.unique(g.column("cell").to_numpy()))
    cells = sorted(cov_parents | act_cells)
    index = {c: i for i, c in enumerate(cells)}

    frames = []
    ts_col = g.column("ts").to_pylist()
    cell_col = g.column("cell").to_numpy()
    moving = g.column("moving_minutes").to_numpy()
    large = g.column("large_minutes").to_numpy()
    by_ts: dict = {}
    for i, ts in enumerate(ts_col):
        by_ts.setdefault(ts, []).append(i)
    for ts in sorted(by_ts):
        rows = by_ts[ts]
        idx, a, lg = [], [], []
        for r in rows:
            va = int(round(10 * moving[r] / bucket_min))
            vl = int(round(10 * (large[r] or 0) / bucket_min))
            if va == 0 and vl == 0:
                continue
            idx.append(index[int(cell_col[r])])
            a.append(va)
            lg.append(vl)
        frames.append({"t": ts.strftime("%H:%M"), "i": idx, "a": a, "l": lg})

    return {
        "version": 1,
        "date": day.isoformat(),
        "mode": "air",
        "source": source,
        "license": "Data: adsb.lol globe_history, Open Database License (ODbL) 1.0",
        "res": res,
        "bucket_min": bucket_min,
        "value_scale": 10,  # frame values are mean concurrent aircraft x 10
        "summary": s,
        "series": series,
        "cells": [format(c, "x") for c in cells],
        "boundaries": [_boundary(c) for c in cells],
        "coverage": sorted(index[c] for c in cov_parents),
        "frames": frames,
    }
