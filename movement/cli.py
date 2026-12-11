"""Command line entry points.

    python -m movement air-day --date 2026-12-09 --out out
    python -m movement web --date 2026-12-09 --out out
    python -m movement trips --date 2026-12-09 --out out
    python -m movement sea-sweep --out chunks [--tiles tiles.json]
    python -m movement sea-discover --out meta
    python -m movement sea-day --date 2026-12-10 --chunks chunks --out out

air-day streams one day of adsb.lol history and writes the tracks, grid and
coverage layers, then the web exports (map frames and globe flight paths).
web and trips rebuild one export from files already on disk.

sea-sweep takes one snapshot of every vessel heard in the last 30 minutes and
writes three files named after the sweep time: sea-<date>T<HHMM>-tracks-open
(only feeds whose positions may be republished), -grid (counts per H3 cell,
all usable feeds) and -run.json. sea-discover lists the 10-degree tiles that
have had any vessel in the last day, so sweeps can skip empty ocean. sea-day
merges a day's sweeps into the same layers as air.
"""

from __future__ import annotations

import argparse
import datetime as dt
import io
import json
import logging
import os
import sys
import time

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from movement import frames, grid, roads, sea, store, transit, transit_routes, trips
from movement.adapters import adsblol_history, gtfs_rt, openwaters_ais, road_sensors

log = logging.getLogger("movement")


def _date(s: str) -> dt.date:
    if s == "yesterday":
        return dt.datetime.now(dt.timezone.utc).date() - dt.timedelta(days=1)
    return dt.date.fromisoformat(s)


def air_day(args) -> dict:
    day = args.date
    tracks_path = store.path(args.out, "tracks", "air", day)
    t0 = time.time()
    if args.tar:
        with open(args.tar, "rb") as f:
            stats = adsblol_history.ingest_stream(
                io.BufferedReader(f, 8 << 20), day, tracks_path,
                workers=args.workers, limit_files=args.limit_files,
            )
    else:
        stats = adsblol_history.ingest_day(
            day, tracks_path, instance=args.instance,
            workers=args.workers, limit_files=args.limit_files,
        )
    log.info("tracks: %s", stats)

    tracks = pq.read_table(tracks_path)
    g = grid.grid_from_tracks(tracks)
    pq.write_table(g, store.path(args.out, "grid", "air", day), **store.parquet_options(g.schema))
    cov = grid.coverage_from_tracks(tracks, day)
    pq.write_table(cov, store.path(args.out, "coverage", "air", day), **store.parquet_options(cov.schema))
    log.info("grid rows %d, coverage cells %d", g.num_rows, cov.num_rows)

    web = frames.export(tracks, g, cov, day, source=adsblol_history.SOURCE)
    with open(store.path(args.out, "web", "air", day, "json"), "w") as f:
        json.dump(web, f, separators=(",", ":"))
    trip_stats = write_trips(tracks, day, args.out)
    stats.update({
        "date": day.isoformat(),
        "trips": trip_stats,
        "grid_rows": g.num_rows,
        "coverage_cells": cov.num_rows,
        "summary": web["summary"],
        "total_seconds": round(time.time() - t0, 1),
    })
    return stats


def write_trips(tracks, day: dt.date, out: str) -> dict:
    """Flight paths for the globe, one binary file per class."""
    built = trips.build(tracks, day)
    result = dict(built["stats"])
    for cls in ("large", "other"):
        text = trips.pack_json(built[cls], day, adsblol_history.SOURCE, cls)
        with open(store.path(out, "web", "air", day, "json", suffix=f"-trips-{cls}"), "w") as f:
            f.write(text)
        result[cls] = {"trips": built[cls]["n_trips"], "points": int(len(built[cls]["lon"])), "bytes": len(text)}
    log.info("trips: %s", result)
    return result


def trips_only(args) -> dict:
    tracks = pq.read_table(store.path(args.out, "tracks", "air", args.date))
    return write_trips(tracks, args.date, args.out)


def web_only(args) -> dict:
    day = args.date
    tracks = pq.read_table(store.path(args.out, "tracks", "air", day))
    g = pq.read_table(store.path(args.out, "grid", "air", day))
    cov = pq.read_table(store.path(args.out, "coverage", "air", day))
    web = frames.export(tracks, g, cov, day, source=adsblol_history.SOURCE)
    with open(store.path(args.out, "web", "air", day, "json"), "w") as f:
        json.dump(web, f, separators=(",", ":"))
    return web["summary"]


def _write(table: pa.Table, path: str) -> None:
    pq.write_table(table, path, **store.parquet_options(table.schema))


def _load_tiles(path: str | None) -> list[tuple[int, int, int, int]]:
    if path and os.path.exists(path):
        with open(path) as f:
            tiles = [tuple(t) for t in json.load(f)["tiles"]]
        if tiles:
            return tiles
    log.info("no tile list, sweeping the whole world")
    return openwaters_ais.world_tiles()


def sea_sweep(args) -> dict:
    tiles = _load_tiles(args.tiles)
    obs, stats = openwaters_ais.sweep(tiles, max_age=args.max_age, rps=args.rps)
    when = dt.datetime.strptime(stats["sweep_ts"], "%Y-%m-%dT%H:%M:%SZ")
    stem = os.path.join(args.out, f"sea-{when:%Y-%m-%dT%H%M}")
    os.makedirs(args.out, exist_ok=True)
    public = sea.public_tracks(obs, openwaters_ais.redistributable)
    _write(public, f"{stem}-tracks-open.parquet")
    g = sea.sweep_grid(obs)
    _write(g, f"{stem}-grid.parquet")
    per_tile = stats.pop("per_tile")
    stats.update({
        "public_rows": public.num_rows,
        "grid_cells": g.num_rows,
        "tiles_with_vessels": sum(1 for n in per_tile.values() if n),
    })
    with open(f"{stem}-run.json", "w") as f:
        json.dump(stats, f, indent=1)
    return stats


def sea_discover(args) -> dict:
    _, stats = openwaters_ais.sweep(openwaters_ais.world_tiles(), max_age=args.max_age, rps=args.rps)
    keep = [[int(x) for x in k.split(",")] for k, n in stats["per_tile"].items() if n > 0]
    os.makedirs(args.out, exist_ok=True)
    doc = {"generated": stats["sweep_ts"], "max_age": args.max_age, "tile_deg": openwaters_ais.TILE_DEG,
           "vessels": stats["vessels"], "tiles": keep}
    with open(os.path.join(args.out, "tiles.json"), "w") as f:
        json.dump(doc, f)
    return {k: v for k, v in doc.items() if k != "tiles"} | {"tiles": len(keep), "of": len(stats["per_tile"]),
                                                              "tile_errors": stats["tile_errors"]}


def _dedupe_tracks(t: pa.Table) -> pa.Table:
    """One row per vessel per report minute, sorted by vessel then time."""
    if t.num_rows == 0:
        return t
    t = t.unify_dictionaries().combine_chunks()
    ent = t.column("entity_id").cast(pa.string()).to_numpy(zero_copy_only=False)
    ts = t.column("ts").cast(pa.int64()).to_numpy()
    order = np.lexsort((ts, ent))
    ent, ts = ent[order], ts[order]
    keep = np.ones(len(order), bool)
    keep[1:] = (ent[1:] != ent[:-1]) | (ts[1:] != ts[:-1])
    return t.take(pa.array(order[keep]))


def sea_attribution(runs: list[dict]) -> str:
    """One credit line from the per-feed attributions Open Waters returns."""
    base = "Open Waters AIS (https://openwaters.io/ais/)"
    credits: dict[str, str] = {}
    for r in runs:
        for k, v in (r.get("attribution") or {}).items():
            credits[k] = v[len(base):].lstrip(". ").strip() if v.startswith(base) else v.strip()
    parts = [v for k, v in sorted(credits.items()) if v and k != "station"]
    if "station" in credits:
        parts.append("Volunteer receivers, ODbL 1.0")
    return base + ". " + " ".join(p if p.endswith(".") else p + "." for p in parts)


def sea_day(args) -> dict:
    day = args.date
    prefix = f"sea-{day.isoformat()}T"
    names = sorted(n for n in os.listdir(args.chunks) if n.startswith(prefix))
    grids = [pq.read_table(os.path.join(args.chunks, n)) for n in names if n.endswith("-grid.parquet")]
    tracks = [pq.read_table(os.path.join(args.chunks, n)) for n in names if n.endswith("-tracks-open.parquet")]
    runs = []
    for n in names:
        if n.endswith("-run.json"):
            with open(os.path.join(args.chunks, n)) as f:
                runs.append(json.load(f))
    if not grids:
        raise SystemExit(f"no sweeps for {day} in {args.chunks}")

    g = sea.day_grid(pa.concat_tables(grids))
    _write(g, store.path(args.out, "grid", "sea", day))
    cov = sea.day_coverage(g, day)
    _write(cov, store.path(args.out, "coverage", "sea", day))
    t = _dedupe_tracks(pa.concat_tables(tracks)) if tracks else sea.TRACKS_SEA.empty_table()
    _write(t, store.path(args.out, "tracks", "sea", day))

    attribution = sea_attribution(runs)
    web = frames.export_sea(g, cov, day, attribution)
    with open(store.path(args.out, "web", "sea", day, "json"), "w") as f:
        json.dump(web, f, separators=(",", ":"))

    vessels = [r["vessels"] for r in runs]
    buckets = sorted({r["sweep_ts"][11:13] + (":00" if int(r["sweep_ts"][14:16]) < 30 else ":30") for r in runs})
    all_buckets = [f"{h:02d}:{m:02d}" for h in range(24) for m in (0, 30)]
    feeds: dict[str, int] = {}
    for r in runs:
        for k, n in r.get("by_feed", {}).items():
            feeds[k] = feeds.get(k, 0) + n
    return {
        "date": day.isoformat(),
        "mode": "sea",
        "sweeps": len(runs),
        "buckets_missing": [b for b in all_buckets if b not in buckets],
        "vessels_per_sweep": {"mean": round(float(np.mean(vessels)), 1) if vessels else 0,
                              "min": min(vessels, default=0), "max": max(vessels, default=0)},
        "feed_share": {k: round(n / max(1, sum(feeds.values())), 3) for k, n in
                       sorted(feeds.items(), key=lambda kv: -kv[1])},
        "left_out_aisstream_mean": round(float(np.mean([r.get("left_out_aisstream", 0) for r in runs])), 1)
        if runs else 0,
        "public_rows": t.num_rows,
        "public_vessels": int(pc.count_distinct(t.column("entity_id").cast(pa.string())).as_py()) if t.num_rows else 0,
        "grid_rows": g.num_rows,
        "coverage_cells": cov.num_rows,
        "attribution": attribution,
        "summary": web["summary"],
    }


def transit_sweep(args) -> dict:
    feeds = gtfs_rt.load_feeds()
    if args.limit:
        feeds = feeds[: args.limit]
    meta = {f["id"]: f for f in feeds}
    routes = transit_routes.load(args.routes).get("feeds", {})
    obs, stats = gtfs_rt.sweep(feeds, workers=args.workers)
    obs = transit.place_at_stops(obs, routes)
    stats.update({"placed_at_stops": int(pc.sum(obs.column("at_stop")).as_py() or 0), "vehicles": obs.num_rows})
    when = dt.datetime.strptime(stats["sweep_ts"], "%Y-%m-%dT%H:%M:%SZ")
    stem = os.path.join(args.out, f"transit-{when:%Y-%m-%dT%H%M}")
    os.makedirs(args.out, exist_ok=True)
    public = transit.public_tracks(obs, routes, meta)
    _write(public, f"{stem}-tracks-open.parquet")
    g = transit.sweep_grid(obs, routes, meta)
    _write(g, f"{stem}-grid.parquet")
    by_lic: dict[str, int] = {}
    for f, n in zip(*np.unique(np.array(obs.column("feed").to_pylist(), dtype=object), return_counts=True)) \
            if obs.num_rows else []:
        lic = meta[f]["licence"]
        by_lic[lic] = by_lic.get(lic, 0) + int(n)
    stats.update({
        "by_licence": by_lic,
        "by_kind": transit.kind_counts(obs, routes, meta),
        "routes_map_feeds": len(routes),
        "public_rows": public.num_rows,
        "grid_cells": g.num_rows,
        "attribution": sorted({meta[f]["attribution"] for f in set(obs.column("feed").to_pylist())
                               if meta[f]["licence"] == "open"}),
    })
    with open(f"{stem}-run.json", "w") as f:
        json.dump(stats, f, indent=0, ensure_ascii=False)
    return {k: v for k, v in stats.items() if k not in ("per_feed", "attribution")}


def transit_routes_cmd(args) -> dict:
    run = None
    if args.sweep_run and os.path.exists(args.sweep_run):
        with open(args.sweep_run) as f:
            run = json.load(f)
    doc, stats = transit_routes.build(gtfs_rt.load_feeds(), transit_routes.load(args.previous), run,
                                      workers=args.workers, budget_s=args.budget)
    os.makedirs(args.out, exist_ok=True)
    transit_routes.save(doc, os.path.join(args.out, "routes.json.gz"))
    return stats


def transit_day(args) -> dict:
    day = args.date
    prefix = f"transit-{day.isoformat()}T"
    names = sorted(n for n in os.listdir(args.chunks) if n.startswith(prefix))
    grids = [pq.read_table(os.path.join(args.chunks, n)) for n in names if n.endswith("-grid.parquet")]
    tracks = [pq.read_table(os.path.join(args.chunks, n)) for n in names if n.endswith("-tracks-open.parquet")]
    runs = []
    for n in names:
        if n.endswith("-run.json"):
            with open(os.path.join(args.chunks, n)) as f:
                runs.append(json.load(f))
    if not grids:
        raise SystemExit(f"no sweeps for {day} in {args.chunks}")
    # Sweeps written before a column was added lack it; those values read as null.
    g = transit.day_grid(pa.concat_tables(grids, promote_options="default"))
    _write(g, store.path(args.out, "grid", "transit", day))
    cov = transit.day_coverage(g, day)
    _write(cov, store.path(args.out, "coverage", "transit", day))
    t = (_dedupe_tracks(pa.concat_tables(tracks, promote_options="default")) if tracks
         else transit.TRACKS_TRANSIT.empty_table())
    _write(t, store.path(args.out, "tracks", "transit", day))
    credits = sorted({a for r in runs for a in r.get("attribution", [])})
    attribution = ("Transit feeds listed in the Transitland Atlas. Open-licence feeds: " + "; ".join(credits[:40])
                   + (f"; and {len(credits) - 40} more" if len(credits) > 40 else "") + ".")
    web = frames.export_transit(g, cov, day, attribution)
    with open(store.path(args.out, "web", "transit", day, "json"), "w") as f:
        json.dump(web, f, separators=(",", ":"))
    vehicles = [r["vehicles"] for r in runs]
    buckets = sorted({r["sweep_ts"][11:13] + (":00" if int(r["sweep_ts"][14:16]) < 30 else ":30") for r in runs})
    kinds: dict[str, int] = {}
    for r in runs:
        for k, n in r.get("by_kind", {}).items():
            kinds[k] = kinds.get(k, 0) + n
    return {
        "date": day.isoformat(), "mode": "transit", "sweeps": len(runs),
        "buckets_missing": [f"{h:02d}:{m:02d}" for h in range(24) for m in (0, 30)
                            if f"{h:02d}:{m:02d}" not in buckets],
        "vehicles_per_sweep": {"mean": round(float(np.mean(vehicles)), 1) if vehicles else 0,
                               "min": min(vehicles, default=0), "max": max(vehicles, default=0)},
        "kind_share": {k: round(n / max(1, sum(kinds.values())), 3) for k, n in
                       sorted(kinds.items(), key=lambda kv: -kv[1])},
        "feeds_ok_mean": round(float(np.mean([r["feeds_ok"] for r in runs])), 1) if runs else 0,
        "feeds": runs[-1]["feeds"] if runs else 0,
        "public_rows": t.num_rows, "public_vehicles": transit.unique_vehicles(t),
        "grid_rows": g.num_rows, "coverage_cells": cov.num_rows,
        "attribution": attribution, "summary": web["summary"],
    }


def road_sweep(args) -> dict:
    names = args.sources.split(",") if args.sources else None
    obs, stats = road_sensors.sweep(names)
    when = dt.datetime.strptime(stats["sweep_ts"], "%Y-%m-%dT%H:%M:%SZ")
    stem = os.path.join(args.out, f"road-{when:%Y-%m-%dT%H%M}")
    os.makedirs(args.out, exist_ok=True)
    open_src = [k for k, v in road_sensors.SOURCES.items() if v["licence"] == "open"]
    public = obs.filter(pc.is_in(obs.column("source"), pa.array(open_src)))
    _write(public, f"{stem}-sites-open.parquet")
    g = roads.sweep_grid(obs)
    _write(g, f"{stem}-grid.parquet")
    stats.update({"public_sites": public.num_rows, "grid_cells": g.num_rows})
    with open(f"{stem}-run.json", "w") as f:
        json.dump(stats, f, indent=1, ensure_ascii=False)
    return stats


def road_day(args) -> dict:
    day = args.date
    prefix = f"road-{day.isoformat()}T"
    names = sorted(n for n in os.listdir(args.chunks) if n.startswith(prefix))
    grids = [pq.read_table(os.path.join(args.chunks, n)) for n in names if n.endswith("-grid.parquet")]
    sites = [pq.read_table(os.path.join(args.chunks, n)) for n in names if n.endswith("-sites-open.parquet")]
    runs = []
    for n in names:
        if n.endswith("-run.json"):
            with open(os.path.join(args.chunks, n)) as f:
                runs.append(json.load(f))
    if not grids:
        raise SystemExit(f"no sweeps for {day} in {args.chunks}")
    g = roads.day_grid(pa.concat_tables(grids))
    _write(g, store.path(args.out, "grid", "road", day))
    cov = roads.day_coverage(g, day)
    _write(cov, store.path(args.out, "coverage", "road", day))
    s = pa.concat_tables(sites) if sites else road_sensors.OBS.empty_table()
    if s.num_rows:
        s = _q_dedupe_sites(s)
    _write(s, store.path(args.out, "sites", "road", day))
    attribution = {}
    for r in runs:
        attribution.update(r.get("attribution", {}))
    web = roads.export_road(g, cov, day, attribution)
    with open(store.path(args.out, "web", "road", day, "json"), "w") as f:
        json.dump(web, f, separators=(",", ":"))
    errors: dict[str, int] = {}
    for r in runs:
        for k, v in r.get("sources", {}).items():
            if v.get("error") or not v.get("sites"):
                errors[k] = errors.get(k, 0) + 1
    buckets = sorted({r["sweep_ts"][11:13] + (":00" if int(r["sweep_ts"][14:16]) < 30 else ":30") for r in runs})
    return {
        "date": day.isoformat(), "mode": "road", "sweeps": len(runs),
        "buckets_missing": [f"{h:02d}:{m:02d}" for h in range(24) for m in (0, 30)
                            if f"{h:02d}:{m:02d}" not in buckets],
        "sweeps_with_source_down": errors,
        "public_rows": s.num_rows, "grid_rows": g.num_rows, "coverage_cells": cov.num_rows,
        "attribution": attribution, "summary": web.get("summary", {}),
    }


def _q_dedupe_sites(t: pa.Table) -> pa.Table:
    """One row per source, site and measurement time."""
    key = [f"{a}|{b}|{c}" for a, b, c in zip(t.column("source").to_pylist(), t.column("site_id").to_pylist(),
                                             t.column("measured_ts").cast(pa.int64()).to_pylist())]
    _, first = np.unique(np.array(key, dtype=object), return_index=True)
    return t.take(pa.array(np.sort(first)))


def road_index(args) -> dict:
    t = roads.parse_de_index(road_sensors.get(roads.DE_INDEX_URL))
    os.makedirs(args.out, exist_ok=True)
    _write(t, os.path.join(args.out, "road-index-de-truck-toll.parquet"))
    summ = {"series": "Germany, daily truck toll mileage index (2021 = 100)", "credit": roads.DE_INDEX_CREDIT,
            **roads.de_index_summary(t)}
    with open(os.path.join(args.out, "road-index-de-truck-toll.json"), "w") as f:
        json.dump(summ, f, indent=1, ensure_ascii=False)
    return summ


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="movement")
    sub = p.add_subparsers(dest="cmd", required=True)

    a = sub.add_parser("air-day", help="ingest one day of adsb.lol history")
    a.add_argument("--date", type=_date, required=True, help="YYYY-MM-DD or 'yesterday' (UTC)")
    a.add_argument("--out", default="out")
    a.add_argument("--workers", type=int, default=None)
    a.add_argument("--instance", default="prod-0")
    a.add_argument("--tar", help="read a local tar instead of streaming the release")
    a.add_argument("--limit-files", type=int, default=None, help="stop after N aircraft (testing)")
    a.set_defaults(fn=air_day)

    w = sub.add_parser("web", help="rebuild the web export from files on disk")
    w.add_argument("--date", type=_date, required=True)
    w.add_argument("--out", default="out")
    w.set_defaults(fn=web_only)

    t = sub.add_parser("trips", help="rebuild the globe's flight paths from tracks on disk")
    t.add_argument("--date", type=_date, required=True)
    t.add_argument("--out", default="out")
    t.set_defaults(fn=trips_only)

    sw = sub.add_parser("sea-sweep", help="one snapshot of vessels heard in the last 30 minutes")
    sw.add_argument("--out", default="chunks")
    sw.add_argument("--tiles", help="tiles.json from sea-discover; default is the whole world")
    sw.add_argument("--max-age", default="30m")
    sw.add_argument("--rps", type=float, default=openwaters_ais.REQUESTS_PER_S)
    sw.set_defaults(fn=sea_sweep)

    sd = sub.add_parser("sea-discover", help="list the 10-degree tiles that have vessels")
    sd.add_argument("--out", default="meta")
    sd.add_argument("--max-age", default="24h")
    sd.add_argument("--rps", type=float, default=openwaters_ais.REQUESTS_PER_S)
    sd.set_defaults(fn=sea_discover)

    sy = sub.add_parser("sea-day", help="merge a day's sweeps into tracks, grid, coverage and map frames")
    sy.add_argument("--date", type=_date, required=True)
    sy.add_argument("--chunks", default="chunks")
    sy.add_argument("--out", default="out")
    sy.set_defaults(fn=sea_day)

    ts_ = sub.add_parser("transit-sweep", help="one snapshot of every keyless GTFS Realtime vehicle feed")
    ts_.add_argument("--out", default="chunks")
    ts_.add_argument("--routes", help="routes.json.gz from transit-routes")
    ts_.add_argument("--workers", type=int, default=24)
    ts_.add_argument("--limit", type=int, default=None, help="only the first N feeds (testing)")
    ts_.set_defaults(fn=transit_sweep)

    tr = sub.add_parser("transit-routes", help="build the route-type map from the feeds' timetables")
    tr.add_argument("--previous", help="the last routes.json.gz, kept for timetables that fail")
    tr.add_argument("--sweep-run", help="a recent transit sweep's run.json, to find feeds that need trip maps")
    tr.add_argument("--out", default="meta")
    tr.add_argument("--workers", type=int, default=8)
    tr.add_argument("--budget", type=int, default=2400, help="seconds before skipping remaining timetables")
    tr.set_defaults(fn=transit_routes_cmd)

    td = sub.add_parser("transit-day", help="merge a day's transit sweeps")
    td.add_argument("--date", type=_date, required=True)
    td.add_argument("--chunks", default="chunks")
    td.add_argument("--out", default="out")
    td.set_defaults(fn=transit_day)

    rs_ = sub.add_parser("road-sweep", help="one reading of every open road-sensor feed")
    rs_.add_argument("--out", default="chunks")
    rs_.add_argument("--sources", help="comma-separated subset, e.g. fi-digitraffic,hk-td")
    rs_.set_defaults(fn=road_sweep)

    rd = sub.add_parser("road-day", help="merge a day's road sweeps")
    rd.add_argument("--date", type=_date, required=True)
    rd.add_argument("--chunks", default="chunks")
    rd.add_argument("--out", default="out")
    rd.set_defaults(fn=road_day)

    ri = sub.add_parser("road-index", help="download Germany's daily truck toll mileage index")
    ri.add_argument("--out", default="meta")
    ri.set_defaults(fn=road_index)

    args = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    result = args.fn(args)
    json.dump(result, sys.stdout, indent=2, default=str)
    print()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
