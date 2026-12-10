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


def frame_payload(grid_table: pa.Table, coverage: pa.Table, res: int, bucket_min: int,
                  primary: str = "moving_minutes", secondary: str = "large_minutes") -> dict:
    """Cells, outlines, coverage and per-bucket values (mean concurrent x 10)
    for a map, rolled up from any grid."""
    g = rollup(grid_table, res, bucket_min)
    cov_parents = {h3i.cell_to_parent(int(c), res) for c in coverage.column("cell").to_numpy()}
    act_cells = set(int(c) for c in np.unique(g.column("cell").to_numpy()))
    cells = sorted(cov_parents | act_cells)
    index = {c: i for i, c in enumerate(cells)}

    frames = []
    ts_col = g.column("ts").to_pylist()
    cell_col = g.column("cell").to_numpy()
    a_col = g.column(primary).to_numpy(zero_copy_only=False)
    l_col = g.column(secondary).to_numpy(zero_copy_only=False)
    by_ts: dict = {}
    for i, ts in enumerate(ts_col):
        by_ts.setdefault(ts, []).append(i)
    for ts in sorted(by_ts):
        idx, a, lg = [], [], []
        for r in by_ts[ts]:
            va = int(round(10 * (a_col[r] or 0) / bucket_min))
            vl = int(round(10 * (l_col[r] or 0) / bucket_min))
            if va == 0 and vl == 0:
                continue
            idx.append(index[int(cell_col[r])])
            a.append(va)
            lg.append(vl)
        frames.append({"t": ts.strftime("%H:%M"), "i": idx, "a": a, "l": lg})
    return {
        "res": res,
        "bucket_min": bucket_min,
        "value_scale": 10,  # frame values are mean concurrent entities x 10
        "cells": [format(c, "x") for c in cells],
        "boundaries": [_boundary(c) for c in cells],
        "coverage": sorted(index[c] for c in cov_parents),
        "frames": frames,
    }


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
    return {
        "version": 1,
        "date": day.isoformat(),
        "mode": "air",
        "source": source,
        "license": "Data: adsb.lol globe_history, Open Database License (ODbL) 1.0",
        "summary": s,
        "series": series,
        **frame_payload(grid_table, coverage, res, bucket_min),
    }


def sea_summary(grid_table: pa.Table, coverage: pa.Table) -> tuple[dict, dict]:
    per = _q("""
        SELECT ts, sum(entity_minutes) / any_value(bucket_min) AS vessels,
               sum(moving_minutes) / any_value(bucket_min) AS moving,
               sum(cargo_minutes) / any_value(bucket_min) AS cargo,
               sum(tanker_minutes) / any_value(bucket_min) AS tanker,
               sum(passenger_minutes) / any_value(bucket_min) AS passenger,
               sum(fishing_minutes) / any_value(bucket_min) AS fishing
        FROM g GROUP BY ts ORDER BY ts
    """, g=grid_table)
    v = per.column("vessels").to_numpy()
    times = [t.strftime("%H:%M") for t in per.column("ts").to_pylist()]
    cov_cells = coverage.column("cell").to_numpy()
    cov_km2 = float(sum(h3i.cell_area(int(c), unit="km^2") for c in cov_cells))
    mean = lambda k: round(float(per.column(k).to_numpy().mean()), 1) if per.num_rows else 0.0  # noqa: E731
    i_peak = int(np.argmax(v)) if len(v) else 0
    s = {
        "buckets": int(per.num_rows),
        "vessels_mean": mean("vessels"),
        "vessels_peak": int(round(v[i_peak])) if len(v) else 0,
        "vessels_peak_utc": times[i_peak] if times else None,
        "moving_mean": mean("moving"),
        "cargo_mean": mean("cargo"),
        "tanker_mean": mean("tanker"),
        "passenger_mean": mean("passenger"),
        "fishing_mean": mean("fishing"),
        "coverage_cells_res3": int(len(cov_cells)),
        "coverage_km2": round(cov_km2),
        "coverage_share_of_earth": round(cov_km2 / EARTH_KM2, 3),
    }
    series = {"time": times, **{k: [round(float(x), 1) for x in per.column(k).to_numpy()]
                                 for k in ("vessels", "moving", "cargo", "tanker")}}
    return s, series


def export_sea(grid_table: pa.Table, coverage: pa.Table, day: dt.date, attribution: str,
               res: int = WEB_RES, bucket_min: int = WEB_BUCKET_MIN) -> dict:
    s, series = sea_summary(grid_table, coverage)
    return {
        "version": 1,
        "date": day.isoformat(),
        "mode": "sea",
        "source": "openwaters",
        "license": attribution,
        "summary": s,
        "series": series,
        **frame_payload(grid_table, coverage, res, bucket_min, primary="entity_minutes", secondary="large_minutes"),
    }


def transit_summary(grid_table: pa.Table, coverage: pa.Table) -> tuple[dict, dict]:
    kinds = ("rail", "metro", "tram", "bus", "ferry")
    sums = ", ".join(f"sum({k}_minutes) / any_value(bucket_min) AS {k}" for k in kinds)
    per = _q(f"""
        SELECT ts, sum(entity_minutes) / any_value(bucket_min) AS vehicles,
               sum(moving_minutes) / any_value(bucket_min) AS moving, {sums}
        FROM g GROUP BY ts ORDER BY ts
    """, g=grid_table)
    v = per.column("vehicles").to_numpy()
    times = [t.strftime("%H:%M") for t in per.column("ts").to_pylist()]
    cov_cells = coverage.column("cell").to_numpy()
    cov_km2 = float(sum(h3i.cell_area(int(c), unit="km^2") for c in cov_cells))
    mean = lambda k: round(float(per.column(k).to_numpy().mean()), 1) if per.num_rows else 0.0  # noqa: E731
    i_peak = int(np.argmax(v)) if len(v) else 0
    s = {
        "buckets": int(per.num_rows),
        "vehicles_mean": mean("vehicles"),
        "vehicles_peak": int(round(v[i_peak])) if len(v) else 0,
        "vehicles_peak_utc": times[i_peak] if times else None,
        "moving_mean": mean("moving"),
        **{f"{k}_mean": mean(k) for k in kinds},
        "coverage_cells_res3": int(len(cov_cells)),
        "coverage_km2": round(cov_km2),
        "coverage_share_of_earth": round(cov_km2 / EARTH_KM2, 4),
    }
    series = {"time": times, **{k: [round(float(x), 1) for x in per.column(k).to_numpy()]
                                 for k in ("vehicles", "rail", "metro", "tram", "bus")}}
    return s, series


def export_transit(grid_table: pa.Table, coverage: pa.Table, day: dt.date, attribution: str,
                   res: int = WEB_RES, bucket_min: int = WEB_BUCKET_MIN) -> dict:
    s, series = transit_summary(grid_table, coverage)
    return {
        "version": 1,
        "date": day.isoformat(),
        "mode": "transit",
        "source": "gtfs-rt",
        "license": attribution,
        "summary": s,
        "series": series,
        **frame_payload(grid_table, coverage, res, bucket_min, primary="entity_minutes", secondary="large_minutes"),
    }
