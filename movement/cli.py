"""Command line entry points.

    python -m movement air-day --date 2026-12-09 --out out
    python -m movement web --date 2026-12-09 --out out
    python -m movement trips --date 2026-12-09 --out out

air-day streams one day of adsb.lol history and writes the tracks, grid and
coverage layers, then the web exports (map frames and globe flight paths).
web and trips rebuild one export from files already on disk.
"""

from __future__ import annotations

import argparse
import datetime as dt
import io
import json
import logging
import sys
import time

import pyarrow.parquet as pq

from movement import frames, grid, store, trips
from movement.adapters import adsblol_history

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

    args = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    result = args.fn(args)
    json.dump(result, sys.stdout, indent=2, default=str)
    print()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
