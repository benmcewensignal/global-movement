"""Routes map for the transit layer: which route is a train, tram, metro or bus.

GTFS Realtime vehicle positions name a route_id (or only a trip_id); the kind
of vehicle is in the feed's static timetable, routes.txt (route_type). This
downloads each timetable linked to a realtime feed, keeps route_id ->
route_type, and trip_id -> route_id for feeds whose vehicles name only trips,
then writes one gzipped JSON map. Run daily; entries from the previous map are
kept for timetables that fail to download.

    python -m movement transit-routes --previous routes.json.gz --sweep-run run.json --out meta
"""

from __future__ import annotations

import concurrent.futures as cf
import csv
import gzip
import io
import json
import logging
import os
import tempfile
import time
import urllib.request
import zipfile

log = logging.getLogger(__name__)

UA = "global-movement/0.1 (+https://github.com/benmcewensignal/global-movement)"
MAX_BYTES = 800 << 20
MAX_TRIPS = 400_000


def _download(url: str, timeout: int = 180) -> str:
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    tmp = tempfile.NamedTemporaryFile(suffix=".zip", delete=False)
    got = 0
    with urllib.request.urlopen(req, timeout=timeout) as r, tmp:
        while chunk := r.read(1 << 20):
            got += len(chunk)
            if got > MAX_BYTES:
                raise ValueError("timetable too large")
            tmp.write(chunk)
    return tmp.name


def _member(z: zipfile.ZipFile, name: str) -> str | None:
    names = [n for n in z.namelist() if n.lower().rsplit("/", 1)[-1] == name]
    return min(names, key=len) if names else None


def _rows(z: zipfile.ZipFile, member: str):
    with z.open(member) as f:
        text = io.TextIOWrapper(f, encoding="utf-8-sig", errors="replace", newline="")
        yield from csv.DictReader(text)


def read_timetable(url: str, want_trips: bool, want_stops: bool = False) -> dict:
    path = _download(url)
    try:
        return _read(path, want_trips, want_stops)
    finally:
        os.unlink(path)


def _read(path: str, want_trips: bool, want_stops: bool = False) -> dict:
    with zipfile.ZipFile(path) as z:
        routes = {}
        m = _member(z, "routes.txt")
        if m:
            for r in _rows(z, m):
                rid, rt = (r.get("route_id") or "").strip(), (r.get("route_type") or "").strip()
                if rid and rt.lstrip("-").isdigit():
                    routes[rid] = int(rt)
        trips = {}
        if want_trips and (m := _member(z, "trips.txt")):
            for i, r in enumerate(_rows(z, m)):
                if i >= MAX_TRIPS:
                    break
                tid, rid = (r.get("trip_id") or "").strip(), (r.get("route_id") or "").strip()
                if tid and rid:
                    trips[tid] = rid
        stops = {}
        if want_stops and (m := _member(z, "stops.txt")):
            for r in _rows(z, m):
                sid = (r.get("stop_id") or "").strip()
                try:
                    stops[sid] = [round(float(r["stop_lat"]), 5), round(float(r["stop_lon"]), 5)]
                except (KeyError, TypeError, ValueError):
                    continue
    return {"routes": routes, "trips": trips, "stops": stops}


def feeds_needing_trips(run: dict | None) -> set[str]:
    """Feeds whose vehicles mostly name a trip but not a route."""
    if not run:
        return set()
    return {s["id"] for s in run.get("per_feed", [])
            if s.get("vehicles") and s.get("with_route", 0) < 0.5 * s["vehicles"] <= s.get("with_trip", 0)}


def feeds_needing_stops(run: dict | None) -> set[str]:
    """Feeds whose vehicles mostly give a stop instead of a position."""
    if not run:
        return set()
    return {s["id"] for s in run.get("per_feed", []) if s.get("stop_only", 0) > s.get("vehicles", 0)}


def build(feeds: list[dict], previous: dict | None = None, run: dict | None = None,
          workers: int = 8, budget_s: int = 2400) -> tuple[dict, dict]:
    need_trips = feeds_needing_trips(run)
    need_stops = feeds_needing_stops(run)
    urls: dict[str, tuple[bool, bool]] = {}
    for f in feeds:
        for u in f.get("static", []):
            t, st = urls.get(u, (False, False))
            urls[u] = (t or f["id"] in need_trips, st or f["id"] in need_stops)
    t0 = time.time()
    tables: dict[str, dict] = {}
    errors: dict[str, str] = {}

    def job(item):
        url, (want_trips, want_stops) = item
        if time.time() - t0 > budget_s:
            return url, None, "skipped: time budget"
        try:
            return url, read_timetable(url, want_trips, want_stops), None
        except Exception as e:  # noqa: BLE001
            return url, None, type(e).__name__ + (f": {e}"[:100] if str(e) else "")

    with cf.ThreadPoolExecutor(workers) as ex:
        for url, table, err in ex.map(job, urls.items()):
            if table is not None:
                tables[url] = table
            else:
                errors[url] = err

    out: dict[str, dict] = {}
    prev = (previous or {}).get("feeds", {})
    for f in feeds:
        routes, trips, stops, ok = {}, {}, {}, False
        for u in f.get("static", []):
            if u in tables:
                ok = True
                for k, v in tables[u]["routes"].items():
                    routes.setdefault(k, v)
                for k, v in tables[u]["trips"].items():
                    trips.setdefault(k, v)
                if f["id"] in need_stops:
                    for k, v in tables[u].get("stops", {}).items():
                        stops.setdefault(k, v)
        if not ok and f["id"] in prev:
            out[f["id"]] = prev[f["id"]]
        elif routes:
            out[f["id"]] = {"routes": routes, **({"trips": trips} if trips else {}), **({"stops": stops} if stops else {})}
    stats = {
        "timetables": len(urls), "downloaded": len(tables), "failed": len(errors),
        "feeds_mapped": len(out), "feeds_with_trip_maps": sum(1 for v in out.values() if v.get("trips")),
        "feeds_with_stop_maps": sum(1 for v in out.values() if v.get("stops")),
        "routes": sum(len(v["routes"]) for v in out.values()),
        "seconds": round(time.time() - t0),
        "errors": dict(sorted(errors.items())[:60]),
    }
    return {"generated": int(time.time()), "feeds": out}, stats


def save(doc: dict, path: str) -> None:
    with gzip.open(path, "wt", encoding="utf-8") as f:
        json.dump(doc, f, separators=(",", ":"))


def load(path: str | None) -> dict:
    if not path:
        return {}
    try:
        with gzip.open(path, "rt", encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return {}
