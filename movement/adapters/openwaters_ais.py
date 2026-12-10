"""Sea adapter: Open Waters AIS (https://openwaters.io/ais/).

Open Waters merges open government feeds (Norway's BarentsWatch, Finland's
Digitraffic), AISHub, aisstream and volunteer receivers, and serves every
vessel's last known position. Anonymous requests must name an area of at most
100 square degrees, so a sweep walks the world in 10 x 10 degree tiles,
politely (REQUESTS_PER_S, well under the published 120 a minute), skipping
tiles that a discovery sweep found empty.

Licensing (https://openwaters.io/ais/#license) differs by source, and each
record keeps its `source`. The API returns one record per vessel, labelled
with the feed that delivered its latest report.
  * barentswatch (NLOD 2.0), digitraffic (CC BY 4.0) and registered volunteer
    stations (`station:...`, ODbL 1.0): positions may be republished with
    attribution. These are the only rows written to public track files.
  * aishub: credited displays and derived statistics are allowed, passing on
    positions or tracks is not. Counted in the grid, never published as rows.
  * anything else the licence page does not list (for example UDP feeders):
    treated like aishub, counts only.
  * aisstream: no published reuse terms, so not used at all. Vessels whose
    latest report came through it are left out of everything, which
    undercounts places where it is the quickest feed. It shuts down on
    31 December 2026, after which those vessels arrive through other feeds.
Personal use of the hosted service is free; commercial use needs a paid plan.
"""

from __future__ import annotations

import datetime as dt
import gzip
import json
import logging
import os
import time
import urllib.error
import urllib.request

import pyarrow as pa

log = logging.getLogger(__name__)

SOURCE = "openwaters"
BASE = os.environ.get("OPENWATERS_BASE", "https://ais.openwaters.io")
UA = "global-movement/0.1 (+https://github.com/benmcewensignal/global-movement)"
TILE_DEG = 10
REQUESTS_PER_S = 1.5
ATTRIBUTION = ("Open Waters AIS (https://openwaters.io/ais/). Sources: BarentsWatch (NLOD 2.0), "
               "Digitraffic (CC BY 4.0), AISHub (https://www.aishub.net), volunteer receivers (ODbL).")

# No ship has sailed south of the Ross Ice Shelf front (about 78.7 S); reports
# beyond it are bad positions, such as one at 88.7 S seen in the first sweep.
MIN_LAT = -79.0

# Sources whose positions may be republished, by prefix of the record's source.
REDISTRIBUTABLE = ("barentswatch", "digitraffic", "station:")
EXCLUDED = ("aisstream",)  # no published reuse terms

OBS = pa.schema([
    pa.field("sweep_ts", pa.timestamp("s", tz="UTC"), nullable=False),
    pa.field("mmsi", pa.int64(), nullable=False),
    pa.field("seen", pa.timestamp("s", tz="UTC"), nullable=False),
    pa.field("lat", pa.float32(), nullable=False),
    pa.field("lon", pa.float32(), nullable=False),
    pa.field("sog_kn", pa.float32()),
    pa.field("cog", pa.float32()),
    pa.field("true_heading", pa.float32()),
    pa.field("nav_status", pa.int8()),
    pa.field("kind", pa.string()),
    pa.field("ship_type", pa.int16()),
    pa.field("name", pa.string()),
    pa.field("callsign", pa.string()),
    pa.field("imo", pa.int64()),
    pa.field("length_m", pa.float32()),
    pa.field("draught_m", pa.float32()),
    pa.field("destination", pa.string()),
    pa.field("flag", pa.string()),
    pa.field("source", pa.string(), nullable=False),
])


def world_tiles(deg: int = TILE_DEG) -> list[tuple[int, int, int, int]]:
    """(min_lat, min_lon, max_lat, max_lon) boxes covering the globe."""
    return [(la, lo, la + deg, lo + deg) for la in range(-90, 90, deg) for lo in range(-180, 180, deg)]


def redistributable(source: str) -> bool:
    return source.startswith(REDISTRIBUTABLE)


def feed_family(source: str) -> str:
    """'station:ed25519:abc' -> 'station'."""
    return source.split(":", 1)[0]


def _get(url: str, retries: int = 4, timeout: int = 90) -> dict:
    for attempt in range(retries + 1):
        req = urllib.request.Request(url, headers={
            "User-Agent": UA, "Accept": "application/json", "Accept-Encoding": "gzip"})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                body = r.read()
                if r.headers.get("Content-Encoding") == "gzip":
                    body = gzip.decompress(body)
                return json.loads(body)
        except urllib.error.HTTPError as e:
            if e.code in (429, 500, 502, 503, 504) and attempt < retries:
                wait = float(e.headers.get("Retry-After") or 5 * (attempt + 1))
                log.warning("HTTP %s on %s, waiting %.0fs", e.code, url, wait)
                time.sleep(wait)
                continue
            raise
        except (urllib.error.URLError, TimeoutError) as e:
            if attempt < retries:
                time.sleep(5 * (attempt + 1))
                continue
            raise e
    raise RuntimeError("unreachable")


def fetch_tile(tile, max_age: str) -> dict:
    a, b, c, d = tile
    return _get(f"{BASE}/v1/vessels?bbox={a},{b},{c},{d}&kind=vessel&max_age={max_age}")


def _num(v, cast=float):
    try:
        return None if v is None else cast(v)
    except (TypeError, ValueError):
        return None


def _ts(s: str | None):
    if not s:
        return None
    try:
        return int(dt.datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp())
    except ValueError:
        return None


def to_records(features: list[dict], sweep_ts: int) -> list[dict]:
    """GeoJSON features -> OBS rows. Drops aisstream records, records without a
    usable position or time, sentinel coordinates and positions on the
    Antarctic ice sheet."""
    out = []
    for f in features:
        p = f.get("properties") or {}
        src = str(p.get("source") or "")
        if not src or src.startswith(EXCLUDED):
            continue
        g = f.get("geometry") or {}
        coords = g.get("coordinates") or []
        if len(coords) < 2:
            continue
        lon, lat = _num(coords[0]), _num(coords[1])
        if lat is None or lon is None or not (MIN_LAT <= lat <= 90 and -180 <= lon <= 180) or (lat == 0 and lon == 0):
            continue
        mmsi = _num(p.get("mmsi") or f.get("id"), int)
        seen = _ts(p.get("seen"))
        if mmsi is None or seen is None:
            continue
        out.append({
            "sweep_ts": sweep_ts, "mmsi": mmsi, "seen": seen, "lat": lat, "lon": lon,
            "sog_kn": _num(p.get("sog")), "cog": _num(p.get("cog")),
            "nav_status": _num(p.get("nav_status"), int), "kind": p.get("kind"),
            "true_heading": _num(p.get("heading")) if _num(p.get("heading")) != 511 else None,
            "ship_type": _num(p.get("type"), int), "name": p.get("name"), "callsign": p.get("callsign"),
            "imo": _num(p.get("imo"), int), "length_m": _num(p.get("length")),
            "draught_m": _num(p.get("draught")), "destination": p.get("destination"),
            "flag": p.get("flag"), "source": src,
        })
    return out


def to_table(records: list[dict]) -> pa.Table:
    cols = {f.name: [r.get(f.name) for r in records] for f in OBS}
    for k in ("sweep_ts", "seen"):
        cols[k] = pa.array(cols[k], pa.int64()).cast(pa.timestamp("s", tz="UTC"))
    return pa.table({f.name: pa.array(cols[f.name], f.type) if not isinstance(cols[f.name], pa.Array)
                     else cols[f.name] for f in OBS}, schema=OBS)


def sweep(tiles, max_age: str = "30m", rps: float = REQUESTS_PER_S, sweep_ts: int | None = None) -> tuple[pa.Table, dict]:
    """Request every tile and keep each vessel's latest report once. Returns
    the observations (aisstream already removed) and sweep statistics."""
    sweep_ts = sweep_ts or int(time.time())
    latest: dict[int, dict] = {}
    excluded: set[int] = set()
    per_tile: dict[str, int] = {}
    attribution: dict[str, str] = {}
    errors = 0
    gap = 1.0 / rps
    t_start = time.time()
    for tile in tiles:
        t0 = time.time()
        try:
            data = fetch_tile(tile, max_age)
        except Exception as e:  # one bad tile shouldn't sink the sweep
            log.warning("tile %s failed: %s", tile, e)
            errors += 1
            data = {}
        feats = data.get("features", [])
        attribution.update(data.get("attribution") or {})
        per_tile[",".join(map(str, tile))] = len(feats)
        for f in feats:
            src = str((f.get("properties") or {}).get("source") or "")
            if src.startswith(EXCLUDED):
                excluded.add(f.get("id"))
        for r in to_records(feats, sweep_ts):
            old = latest.get(r["mmsi"])
            if old is None or r["seen"] > old["seen"]:
                latest[r["mmsi"]] = r
        time.sleep(max(0.0, gap - (time.time() - t0)))
    table = to_table(list(latest.values()))
    families: dict[str, int] = {}
    for src in table.column("source").to_pylist():
        families[feed_family(src)] = families.get(feed_family(src), 0) + 1
    stats = {
        "sweep_ts": dt.datetime.fromtimestamp(sweep_ts, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "max_age": max_age,
        "tiles": len(tiles),
        "tile_errors": errors,
        "vessels": table.num_rows,
        "by_feed": dict(sorted(families.items(), key=lambda kv: -kv[1])),
        "republishable": sum(n for k, n in families.items() if redistributable(k + ":") or redistributable(k)),
        "left_out_aisstream": len(excluded - set(latest)),
        "seconds": round(time.time() - t_start, 1),
        "attribution": {k: v for k, v in attribution.items() if not k.startswith(EXCLUDED)},
        "per_tile": per_tile,
    }
    return table, stats


def discover(max_age: str = "6h", rps: float = REQUESTS_PER_S) -> list[tuple[int, int, int, int]]:
    """Tiles with any vessel in the last max_age."""
    _, stats = sweep(world_tiles(), max_age=max_age, rps=rps)
    keep = [tuple(int(x) for x in k.split(",")) for k, n in stats["per_tile"].items() if n > 0]
    log.info("discovery: %d of %d tiles have vessels", len(keep), stats["tiles"])
    return keep
