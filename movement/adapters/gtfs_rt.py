"""Transit adapter: GTFS Realtime vehicle positions from many public feeds.

Each sweep fetches every feed in movement/data/transit_feeds.json once,
concurrently, and keeps vehicles with a usable position reported in the last
10 minutes. A vehicle's kind (train, metro, tram, bus, ferry) comes from the
route_type of its route in the feed's timetable (routes.txt), looked up in a
routes map built daily by movement.transit_routes.
"""

from __future__ import annotations

import concurrent.futures as cf
import datetime as dt
import gzip
import json
import logging
import os
import time
import urllib.error
import urllib.request

import pyarrow as pa
from google.protobuf.message import DecodeError
from google.transit import gtfs_realtime_pb2

log = logging.getLogger(__name__)

SOURCE = "gtfs-rt"
UA = "global-movement/0.1 (+https://github.com/benmcewensignal/global-movement)"
MAX_AGE_S = 600
FEEDS_PATH = os.path.join(os.path.dirname(os.path.dirname(__file__)), "data", "transit_feeds.json")

OBS = pa.schema([
    pa.field("sweep_ts", pa.timestamp("s", tz="UTC"), nullable=False),
    pa.field("feed", pa.string(), nullable=False),
    pa.field("vehicle_id", pa.string(), nullable=False),
    pa.field("ts", pa.timestamp("s", tz="UTC"), nullable=False),
    pa.field("lat", pa.float32()),  # null when the feed gives only a stop (placed later)
    pa.field("lon", pa.float32()),
    pa.field("bearing", pa.float32()),
    pa.field("speed_mps", pa.float32()),
    pa.field("route_id", pa.string()),
    pa.field("trip_id", pa.string()),
    pa.field("label", pa.string()),
    pa.field("stop_id", pa.string()),
])


def load_feeds(path: str = FEEDS_PATH) -> list[dict]:
    with open(path) as f:
        return json.load(f)["feeds"]


def fetch(feed: dict, timeout: int = 30, retries: int = 1) -> bytes:
    headers = {"User-Agent": UA, "Accept-Encoding": "gzip", **feed.get("headers", {})}
    for attempt in range(retries + 1):
        try:
            req = urllib.request.Request(feed["url"], headers=headers)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                body = r.read()
                if r.headers.get("Content-Encoding") == "gzip" or body[:2] == b"\x1f\x8b":
                    body = gzip.decompress(body)
                return body
        except urllib.error.HTTPError as e:
            if e.code in (429, 500, 502, 503, 504) and attempt < retries:
                time.sleep(3)
                continue
            raise
        except (urllib.error.URLError, TimeoutError, ConnectionError):
            if attempt < retries:
                time.sleep(3)
                continue
            raise
    raise RuntimeError("unreachable")


def parse(blob: bytes, feed_id: str, sweep_ts: int, max_age_s: int = MAX_AGE_S) -> tuple[list[dict], dict]:
    """Vehicles with a position reported within max_age_s of the sweep. A
    vehicle without its own timestamp takes the feed header's. Vehicles that
    report only the stop they are at or approaching (New York's subway, for
    one) are kept with a null position and their stop_id, to be placed at the
    stop by transit.place_at_stops."""
    msg = gtfs_realtime_pb2.FeedMessage()
    msg.ParseFromString(blob)
    header_ts = msg.header.timestamp or 0
    st = {"entities": len(msg.entity), "no_position": 0, "stop_only": 0, "stale": 0, "future": 0, "with_route": 0,
          "with_trip": 0, "with_speed": 0, "header_age_s": sweep_ts - header_ts if header_ts else None}
    latest: dict[str, dict] = {}
    for e in msg.entity:
        if not e.HasField("vehicle"):
            continue
        v = e.vehicle
        if v.HasField("position"):
            lat, lon = v.position.latitude, v.position.longitude
            if not (-90 <= lat <= 90 and -180 <= lon <= 180) or (abs(lat) < 1e-6 and abs(lon) < 1e-6):
                st["no_position"] += 1
                continue
        elif v.stop_id:
            lat = lon = None
        else:
            st["no_position"] += 1
            continue
        ts = v.timestamp or header_ts
        if not ts or sweep_ts - ts > max_age_s:
            st["stale"] += 1
            continue
        if ts - sweep_ts > 300:
            st["future"] += 1
            continue
        vid = v.vehicle.id or v.vehicle.label or e.id
        rec = {
            "sweep_ts": sweep_ts, "feed": feed_id, "vehicle_id": vid, "ts": int(ts), "lat": lat, "lon": lon,
            "bearing": v.position.bearing if lat is not None and v.position.HasField("bearing") else None,
            "speed_mps": v.position.speed if lat is not None and v.position.HasField("speed") else None,
            "route_id": v.trip.route_id or None, "trip_id": v.trip.trip_id or None,
            "label": v.vehicle.label or None, "stop_id": v.stop_id or None,
        }
        old = latest.get(vid)
        if old is None or rec["ts"] >= old["ts"]:
            latest[vid] = rec
    recs = list(latest.values())
    st["stop_only"] = sum(1 for r in recs if r["lat"] is None)
    st["vehicles"] = len(recs) - st["stop_only"]
    st["with_route"] = sum(1 for r in recs if r["route_id"])
    st["with_trip"] = sum(1 for r in recs if r["trip_id"])
    st["with_speed"] = sum(1 for r in recs if r["speed_mps"] is not None)
    return recs, st


def to_table(records: list[dict]) -> pa.Table:
    cols = {f.name: [r.get(f.name) for r in records] for f in OBS}
    arrays = []
    for f in OBS:
        if pa.types.is_timestamp(f.type):
            arrays.append(pa.array(cols[f.name], pa.int64()).cast(f.type))
        else:
            arrays.append(pa.array(cols[f.name], f.type))
    return pa.Table.from_arrays(arrays, schema=OBS)


def _one(feed: dict, sweep_ts: int) -> tuple[list[dict], dict]:
    t0 = time.time()
    st = {"id": feed["id"], "licence": feed["licence"]}
    try:
        blob = fetch(feed)
        st["bytes"] = len(blob)
        recs, p = parse(blob, feed["id"], sweep_ts)
        st.update(p)
    except urllib.error.HTTPError as e:
        recs, st["error"] = [], f"HTTP {e.code}"
    except DecodeError:
        recs, st["error"] = [], "not GTFS Realtime"
    except Exception as e:  # noqa: BLE001 - one feed must not sink the sweep
        recs, st["error"] = [], type(e).__name__ + (f": {e}"[:120] if str(e) else "")
    st["seconds"] = round(time.time() - t0, 2)
    return recs, st


def sweep(feeds: list[dict], workers: int = 24, sweep_ts: int | None = None) -> tuple[pa.Table, dict]:
    sweep_ts = sweep_ts or int(time.time())
    t0 = time.time()
    records: list[dict] = []
    per_feed: list[dict] = []
    with cf.ThreadPoolExecutor(workers) as ex:
        for recs, st in ex.map(lambda f: _one(f, sweep_ts), feeds):
            records.extend(recs)
            per_feed.append(st)
    ok = [s for s in per_feed if "error" not in s]
    stats = {
        "sweep_ts": dt.datetime.fromtimestamp(sweep_ts, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "feeds": len(feeds),
        "feeds_ok": len(ok),
        "feeds_with_vehicles": sum(1 for s in ok if s.get("vehicles")),
        "vehicles": sum(1 for r in records if r["lat"] is not None),
        "stop_only": sum(1 for r in records if r["lat"] is None),
        "bytes": sum(s.get("bytes", 0) for s in per_feed),
        "seconds": round(time.time() - t0, 1),
        "errors": {},
        "per_feed": per_feed,
    }
    for s in per_feed:
        if "error" in s:
            k = s["error"].split(":")[0]
            stats["errors"][k] = stats["errors"].get(k, 0) + 1
    return to_table(records), stats
