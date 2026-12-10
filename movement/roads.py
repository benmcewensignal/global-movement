"""Road layer: sensor flows -> the shared grid as flow cells.

Roads have no tracked entities here, only fixed measuring sites, so the road
grid carries flows rather than entity-minutes. Per H3 cell and half hour:
how many sites reported, the sum of their flows (vehicles per hour passing
the sites), heavy-vehicle flow where the source splits by length or class,
and the flow-weighted mean speed. Sums are comparable over time for the same
sites; across places they reflect how densely each country instruments its
roads, not traffic per kilometre.
"""

from __future__ import annotations

import datetime as dt
import io

import duckdb
import numpy as np
import pyarrow as pa
from h3.api import basic_int as h3i

from movement.grid import COVERAGE_RES, GRID_RES, h3_cells
from movement.schema import COVERAGE

BUCKET_MIN = 30

SWEEP_GRID = pa.schema([
    pa.field("sweep_ts", pa.timestamp("s", tz="UTC"), nullable=False),
    pa.field("bucket_ts", pa.timestamp("s", tz="UTC"), nullable=False),
    pa.field("res", pa.int8(), nullable=False),
    pa.field("cell", pa.uint64(), nullable=False),
    pa.field("source", pa.string(), nullable=False),
    pa.field("sites", pa.int32(), nullable=False),
    pa.field("flow_veh_h", pa.float64(), nullable=False),
    pa.field("heavy_sites", pa.int32(), nullable=False),
    pa.field("heavy_flow_veh_h", pa.float64()),          # flow at sites that split out heavy vehicles
    pa.field("heavy_veh_h", pa.float64()),
    pa.field("speed_flow", pa.float64()),                # sum of speed x flow, for flow-weighted speed
    pa.field("speed_weight", pa.float64()),
])

GRID_ROAD = pa.schema([
    pa.field("ts", pa.timestamp("s", tz="UTC"), nullable=False),
    pa.field("bucket_min", pa.int16(), nullable=False),
    pa.field("res", pa.int8(), nullable=False),
    pa.field("cell", pa.uint64(), nullable=False),
    pa.field("mode", pa.string(), nullable=False),
    pa.field("source", pa.string(), nullable=False),
    pa.field("sites", pa.float64(), nullable=False),         # mean sites reporting across the bucket's sweeps
    pa.field("flow_veh_h", pa.float64(), nullable=False),     # mean of the sweeps' summed flows
    pa.field("heavy_sites", pa.float64()),
    pa.field("heavy_flow_veh_h", pa.float64()),
    pa.field("heavy_veh_h", pa.float64()),
    pa.field("speed_flow", pa.float64()),
    pa.field("speed_weight", pa.float64()),
])

INDEX_DE = pa.schema([
    pa.field("date", pa.date32(), nullable=False),
    pa.field("unadjusted", pa.float32()),
    pa.field("adjusted", pa.float32()),  # calendar and seasonally adjusted (Bundesbank), experimental
])


def _q(sql: str, **tables) -> pa.Table:
    con = duckdb.connect()
    try:
        con.execute("SET TimeZone='UTC'")
        for k, v in tables.items():
            con.register(k, v)
        return con.sql(sql).to_arrow_table()
    finally:
        con.close()


def sweep_grid(obs: pa.Table, res: int = GRID_RES, bucket_min: int = BUCKET_MIN) -> pa.Table:
    if obs.num_rows == 0:
        return SWEEP_GRID.empty_table()
    t = obs.append_column("cell", pa.array(h3_cells(obs.column("lat").to_numpy(), obs.column("lon").to_numpy(), res)))
    out = _q(f"""
        SELECT sweep_ts, time_bucket(INTERVAL '{int(bucket_min)} minutes', sweep_ts) AS bucket_ts,
               {int(res)}::TINYINT AS res, cell, source,
               count(*)::INTEGER AS sites,
               sum(flow_veh_h)::DOUBLE AS flow_veh_h,
               count(heavy_veh_h)::INTEGER AS heavy_sites,
               sum(flow_veh_h) FILTER (WHERE heavy_veh_h IS NOT NULL)::DOUBLE AS heavy_flow_veh_h,
               sum(heavy_veh_h)::DOUBLE AS heavy_veh_h,
               sum(speed_kmh * flow_veh_h) FILTER (WHERE speed_kmh IS NOT NULL)::DOUBLE AS speed_flow,
               sum(flow_veh_h) FILTER (WHERE speed_kmh IS NOT NULL)::DOUBLE AS speed_weight
        FROM t GROUP BY ALL ORDER BY source, cell
    """, t=t)
    return out.cast(SWEEP_GRID)


def day_grid(chunks: pa.Table, bucket_min: int = BUCKET_MIN) -> pa.Table:
    """Average the sweeps that fall in each half hour. A cell missing from a
    sweep (a source down, a site silent) is averaged over the sweeps it was
    in, so outages lower `sites` rather than inventing zero flow."""
    out = _q(f"""
        SELECT bucket_ts AS ts, {int(bucket_min)}::SMALLINT AS bucket_min, any_value(res)::TINYINT AS res,
               cell, 'road' AS mode, source,
               avg(sites) AS sites, avg(flow_veh_h) AS flow_veh_h,
               avg(heavy_sites) AS heavy_sites, avg(heavy_flow_veh_h) AS heavy_flow_veh_h,
               avg(heavy_veh_h) AS heavy_veh_h, avg(speed_flow) AS speed_flow, avg(speed_weight) AS speed_weight
        FROM c GROUP BY bucket_ts, cell, source ORDER BY ts, source, cell
    """, c=chunks)
    return out.cast(GRID_ROAD)


def day_coverage(grid: pa.Table, day: dt.date, res: int = COVERAGE_RES) -> pa.Table:
    if grid.num_rows == 0:
        return COVERAGE.empty_table()
    cells = grid.column("cell").to_numpy()
    uniq, inv = np.unique(cells, return_inverse=True)
    parents = np.fromiter((h3i.cell_to_parent(int(c), res) for c in uniq), dtype=np.uint64, count=len(uniq))
    g = grid.set_column(grid.schema.get_field_index("cell"), "cell", pa.array(parents[inv]))
    out = _q(f"""
        SELECT DATE '{day.isoformat()}' AS date, {int(res)}::TINYINT AS res, cell, 'road' AS mode,
               round(sum(sites) * {BUCKET_MIN})::INTEGER AS entity_minutes,
               round(max(sites))::INTEGER AS entities, min(ts) AS first_ts, max(ts) AS last_ts
        FROM g GROUP BY cell ORDER BY cell
    """, g=g)
    return out.cast(COVERAGE)


def summary(grid: pa.Table) -> dict:
    """Per source: mean sites, total flow per half hour, heavy share, speed."""
    if grid.num_rows == 0:
        return {}
    per = _q("""
        WITH b AS (
            SELECT source, ts, sum(sites) AS sites, sum(flow_veh_h) AS flow,
                   sum(heavy_veh_h) AS heavy, sum(heavy_flow_veh_h) AS heavy_base,
                   sum(speed_flow) AS sf, sum(speed_weight) AS sw
            FROM g GROUP BY source, ts)
        SELECT source, count(*) AS buckets, avg(sites) AS sites, avg(flow) AS flow,
               max(flow) AS flow_peak, arg_max(ts, flow) AS flow_peak_ts,
               sum(heavy) / nullif(sum(heavy_base), 0) AS heavy_share,
               sum(sf) / nullif(sum(sw), 0) AS speed_kmh
        FROM b GROUP BY source ORDER BY source
    """, g=grid)
    out = {}
    for r in per.to_pylist():
        out[r["source"]] = {
            "buckets": int(r["buckets"]),
            "sites_mean": round(float(r["sites"]), 1),
            "flow_veh_h_mean": round(float(r["flow"])),
            "flow_veh_h_peak": round(float(r["flow_peak"])),
            "flow_peak_utc": r["flow_peak_ts"].strftime("%H:%M") if r["flow_peak_ts"] else None,
            "heavy_share": round(float(r["heavy_share"]), 3) if r["heavy_share"] is not None else None,
            "speed_kmh": round(float(r["speed_kmh"]), 1) if r["speed_kmh"] is not None else None,
        }
    return out


# ---------------------------------------------------------------- Germany, daily truck toll mileage index

DE_INDEX_URL = ("https://www.destatis.de/DE/Themen/Branchen-Unternehmen/Industrie-Verarbeitendes-Gewerbe/"
                "Publikationen/Downloads-Konjunktur/statistischer-bericht-lkw-maut-fahrleistungsindex-5421901.xlsx"
                "?__blob=publicationFile")
DE_INDEX_CREDIT = ("Statistisches Bundesamt (Destatis), Deutsche Bundesbank and Bundesamt für Logistik und Mobilität "
                   "(BALM): täglicher Lkw-Maut-Fahrleistungsindex (2021 = 100), Datenlizenz Deutschland, "
                   "Namensnennung 2.0")


def parse_de_index(xlsx: bytes) -> pa.Table:
    """The daily truck toll mileage index from Destatis' weekly workbook
    (sheet csv-42191-b01: one row per day and adjustment)."""
    import openpyxl

    wb = openpyxl.load_workbook(io.BytesIO(xlsx), read_only=True, data_only=True)
    ws = wb["csv-42191-b01"]
    rows = ws.iter_rows(values_only=True)
    header = [str(h or "").strip() for h in next(rows)]
    i_date, i_adj, i_val = header.index("Datum"), header.index("Saisonbereinigung"), header.index("Indexwert")
    by_day: dict[dt.date, dict] = {}
    for r in rows:
        d, kind, v = r[i_date], str(r[i_adj] or "").strip().lower(), r[i_val]
        if not isinstance(d, (dt.date, dt.datetime)) or not isinstance(v, (int, float)):
            continue
        d = d.date() if isinstance(d, dt.datetime) else d
        key = "adjusted" if kind.startswith("kalender") else "unadjusted" if kind.startswith("unbereinigt") else None
        if key:
            by_day.setdefault(d, {})[key] = float(v)
    days = sorted(by_day)
    return pa.table({
        "date": pa.array(days, pa.date32()),
        "unadjusted": pa.array([by_day[d].get("unadjusted") for d in days], pa.float32()),
        "adjusted": pa.array([by_day[d].get("adjusted") for d in days], pa.float32()),
    }, schema=INDEX_DE)


def de_index_summary(t: pa.Table) -> dict:
    rows = [r for r in t.to_pylist() if r["adjusted"] is not None]
    if not rows:
        return {}
    last = rows[-1]
    week = [r["adjusted"] for r in rows[-7:]]
    year_ago = [r for r in rows if r["date"] == last["date"] - dt.timedelta(days=364)]
    return {
        "latest_date": last["date"].isoformat(),
        "latest_adjusted": round(last["adjusted"], 1),
        "last_7_days_adjusted_mean": round(float(np.mean(week)), 1),
        "same_weekday_a_year_earlier": round(year_ago[0]["adjusted"], 1) if year_ago else None,
        "days": len(rows),
    }


def export_road(grid: pa.Table, coverage: pa.Table, day: dt.date, attribution: dict, res: int = 2,
                bucket_min: int = 30) -> dict:
    """Map frames like the other modes: per resolution-2 cell and half hour,
    total flow (a) and heavy-vehicle flow (l), both in vehicles per hour / 10."""
    from movement.frames import _boundary

    if grid.num_rows == 0:
        return {"version": 1, "date": day.isoformat(), "mode": "road", "frames": [], "cells": []}
    cells = grid.column("cell").to_numpy()
    uniq, inv = np.unique(cells, return_inverse=True)
    parents = np.fromiter((h3i.cell_to_parent(int(c), res) for c in uniq), dtype=np.uint64, count=len(uniq))
    g = grid.set_column(grid.schema.get_field_index("cell"), "cell", pa.array(parents[inv]))
    agg = _q(f"""
        SELECT time_bucket(INTERVAL '{int(bucket_min)} minutes', ts) AS ts, cell,
               sum(flow_veh_h) AS flow, sum(heavy_veh_h) AS heavy
        FROM g GROUP BY ALL ORDER BY ts, cell
    """, g=g)
    cov_parents = {h3i.cell_to_parent(int(c), res) for c in coverage.column("cell").to_numpy()}
    all_cells = sorted(cov_parents | {int(c) for c in np.unique(agg.column("cell").to_numpy())})
    index = {c: i for i, c in enumerate(all_cells)}
    frames: dict = {}
    for r in agg.to_pylist():
        f = frames.setdefault(r["ts"], {"t": r["ts"].strftime("%H:%M"), "i": [], "a": [], "l": []})
        f["i"].append(index[int(r["cell"])])
        f["a"].append(int(round((r["flow"] or 0) / 10)))
        f["l"].append(int(round((r["heavy"] or 0) / 10)))
    return {
        "version": 1, "date": day.isoformat(), "mode": "road", "source": "road-sensors",
        "license": attribution, "summary": summary(grid),
        "res": res, "bucket_min": bucket_min, "value_scale": 0.1,
        "value_note": "frame values are vehicles per hour divided by 10, summed over the measuring sites in a cell",
        "cells": [format(c, "x") for c in all_cells], "boundaries": [_boundary(c) for c in all_cells],
        "coverage": sorted(index[c] for c in cov_parents), "frames": [frames[k] for k in sorted(frames)],
    }
