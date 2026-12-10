"""Air adapter: adsb.lol daily history.

Source: https://github.com/adsblol/globe_history_<year>, one release per day,
licensed ODbL 1.0. Each release is a tar split into ~2 GB parts (.tar.aa,
.tar.ab, ...). Inside, traces/<xx>/trace_full_<icao>.json holds one gzipped
JSON file per aircraft with every position received that day.

Trace point layout (readsb README-json):
    [0] seconds after file timestamp   [1] lat   [2] lon
    [3] altitude ft | "ground" | null   [4] ground speed kt   [5] track deg
    [6] flags (1 stale, 2 new leg, 4 geometric vrate, 8 geometric alt)
    [7] vertical rate   [8] aircraft object or null   [9] position source
    [10] geometric altitude ...

This adapter streams the parts over HTTP without writing the tar to disk,
drops position jumps no aircraft could fly, reduces each aircraft to one
sample per minute, fills gaps of up to MAX_GAP_S by linear interpolation
(flagged), and writes TRACKS_AIR rows.
"""

from __future__ import annotations

import concurrent.futures as cf
import datetime as dt
import gzip
import io
import logging
import math
import multiprocessing
import os
import tarfile
import time
import urllib.error
import urllib.request
from collections.abc import Iterator

import numpy as np
import orjson
import pyarrow as pa
import pyarrow.parquet as pq

from movement.schema import FOOT_TO_M, KNOT_TO_MPS, TRACKS_AIR
from movement.store import parquet_options

PARQUET_OPTS = parquet_options(TRACKS_AIR)

log = logging.getLogger(__name__)

SOURCE = "adsblol"
MAX_GAP_S = 300  # fill gaps up to 5 minutes; longer gaps are left unobserved
# Position jumps no aircraft could fly: spoofed GPS, two transponders sharing a
# default address, decoder glitches. A point more than MIN_JUMP_M away from the
# last accepted one at more than MAX_SPEED_MPS is held back, and accepted only
# once JUMP_CONFIRM consecutive held points agree with each other (which also
# recovers when the first point of a trace was the bad one).
MAX_SPEED_MPS = 400.0
MIN_JUMP_M = 5000.0
JUMP_CONFIRM = 3
DEG_M = 111_195.0
BATCH_FILES = 400
URL = "https://github.com/adsblol/globe_history_{year}/releases/download/{tag}/{tag}.tar.{part}"


def release_tag(day: dt.date, instance: str = "prod-0") -> str:
    return f"v{day:%Y.%m.%d}-planes-readsb-{instance}"


def _part_suffixes() -> Iterator[str]:
    for a in "abcdefghijklmnopqrstuvwxyz":
        for b in "abcdefghijklmnopqrstuvwxyz":
            yield a + b


def _open(url: str, start: int = 0, timeout: int = 60):
    req = urllib.request.Request(url, headers={"User-Agent": "global-movement/0.1"})
    if start:
        req.add_header("Range", f"bytes={start}-")
    return urllib.request.urlopen(req, timeout=timeout)


def part_urls(day: dt.date, instance: str = "prod-0") -> list[str]:
    """Discover the tar parts for a day by probing .aa, .ab, ... until a 404."""
    tag = release_tag(day, instance)
    urls = []
    for suffix in _part_suffixes():
        url = URL.format(year=day.year, tag=tag, part=suffix)
        req = urllib.request.Request(url, method="HEAD", headers={"User-Agent": "global-movement/0.1"})
        try:
            urllib.request.urlopen(req, timeout=60).close()
        except urllib.error.HTTPError as e:
            if e.code == 404:
                break
            raise
        urls.append(url)
    if not urls:
        raise FileNotFoundError(f"no release parts found for {tag}")
    return urls


class ChainedHTTPReader(io.RawIOBase):
    """Reads several URLs back to back as one stream, resuming with a Range
    request if a connection drops mid-part."""

    def __init__(self, urls: list[str], retries: int = 5):
        self.urls = list(urls)
        self.retries = retries
        self.idx = 0
        self.offset = 0
        self.resp = None
        self.bytes_read = 0

    def readable(self) -> bool:
        return True

    def _connect(self):
        self.resp = _open(self.urls[self.idx], self.offset)

    def readinto(self, buf) -> int:
        while self.idx < len(self.urls):
            if self.resp is None:
                self._connect()
            for attempt in range(self.retries + 1):
                try:
                    n = self.resp.readinto(buf)
                    break
                except (OSError, urllib.error.URLError) as e:
                    if attempt == self.retries:
                        raise
                    log.warning("read error on part %d at %d: %s; resuming", self.idx, self.offset, e)
                    time.sleep(2 * (attempt + 1))
                    self._connect()
            if n:
                self.offset += n
                self.bytes_read += n
                return n
            self.resp.close()
            self.resp = None
            self.idx += 1
            self.offset = 0
        return 0


def iter_trace_blobs(fileobj) -> Iterator[bytes]:
    """Yield the raw (gzipped) bytes of each trace file in a streamed tar."""
    with tarfile.open(fileobj=fileobj, mode="r|") as tar:
        for member in tar:
            if not member.isfile() or "/trace_full_" not in member.name:
                continue
            f = tar.extractfile(member)
            if f is not None:
                yield f.read()


def _wrap_lon(lon: float) -> float:
    return (lon + 180.0) % 360.0 - 180.0


def _reachable(lat1: float, lon1: float, t1: float, lat2: float, lon2: float, t2: float) -> bool:
    """Could an aircraft get from one position to the other in the time between?"""
    dlat = lat2 - lat1
    dlon = lon2 - lon1
    if dlon > 180:
        dlon -= 360
    elif dlon < -180:
        dlon += 360
    x = dlon * math.cos(math.radians(0.5 * (lat1 + lat2)))
    d2 = (dlat * dlat + x * x) * (DEG_M * DEG_M)
    if d2 <= MIN_JUMP_M * MIN_JUMP_M:
        return True
    dt = max(t2 - t1, 1.0)
    return d2 <= (MAX_SPEED_MPS * dt) ** 2


def plausible_points(trace: list, ts0: float, day_start: int) -> tuple[list, int]:
    """The trace's points inside the day, minus implausible position jumps.
    Returns the kept points and how many were dropped as jumps."""
    day_end = day_start + 86400
    out: list = []
    held: list = []
    dropped = 0
    streak = 0  # index in out where the current run of agreeing points began
    at = alat = alon = None
    for p in trace:
        t = ts0 + p[0]
        if t < day_start or t >= day_end:
            continue
        la, lo = p[1], p[2]
        if la is None or lo is None or not -90.0 <= la <= 90.0:
            dropped += 1
            continue
        if at is not None and not _reachable(alat, alon, at, la, lo, t):
            q = held[-1] if held else None
            if q is not None and _reachable(q[1], q[2], ts0 + q[0], la, lo, t):
                held.append(p)
            else:
                dropped += len(held)
                held = [p]
            if len(held) >= JUMP_CONFIRM:
                # a short run before the jump was the outlier (a bad first fix, say)
                if len(out) - streak < JUMP_CONFIRM:
                    dropped += len(out) - streak
                    del out[streak:]
                streak = len(out)
                out.extend(held)
                q = held[-1]
                at, alat, alon = ts0 + q[0], q[1], q[2]
                held = []
            continue
        dropped += len(held)
        held = []
        out.append(p)
        at, alat, alon = t, la, lo
    return out, dropped + len(held)


def parse_trace(blob: bytes, day_start: int, max_gap_s: int = MAX_GAP_S) -> dict | None:
    """Reduce one aircraft-day trace to one sample per minute.

    Implausible position jumps are dropped first (plausible_points). The
    sample for a minute is the first position received in it. Minutes
    inside a gap of at most max_gap_s, not crossing a new-leg flag, get a
    linearly interpolated position marked interpolated=True.
    """
    raw = gzip.decompress(blob) if blob[:2] == b"\x1f\x8b" else blob
    d = orjson.loads(raw)
    trace = d.get("trace") or []
    if not trace:
        return None
    ts0 = d["timestamp"]
    points, jumps = plausible_points(trace, ts0, day_start)

    minute, lat, lon, alt, gnd, spd, hdg, interp, src, calls = ([] for _ in range(10))
    callsign = None
    category = None
    prev_m = -1
    prev_t = prev_lat = prev_lon = None
    prev_alt = None
    prev_gnd = False

    for p in points:
        t = ts0 + p[0]
        ac = p[8]
        if ac is not None:
            f = ac.get("flight")
            if f:
                callsign = f.strip() or callsign
            c = ac.get("category")
            if c:
                category = c
        m = int((t - day_start) // 60)
        a = p[3]
        is_gnd = a == "ground"
        if a is None or is_gnd:
            a_m = float("nan")
        else:
            a_m = a * FOOT_TO_M
        if a is None and not is_gnd and len(p) > 10 and p[10] is not None:
            a_m = p[10] * FOOT_TO_M  # fall back to geometric altitude

        if m == prev_m:
            prev_t, prev_lat, prev_lon, prev_alt, prev_gnd = t, p[1], p[2], a_m, is_gnd
            continue

        if prev_m >= 0 and m > prev_m + 1 and (t - prev_t) <= max_gap_s and not (p[6] & 2):
            dlon = p[2] - prev_lon
            if dlon > 180:
                dlon -= 360
            elif dlon < -180:
                dlon += 360
            span = t - prev_t
            for mm in range(prev_m + 1, m):
                frac = (day_start + mm * 60 - prev_t) / span
                minute.append(mm)
                lat.append(prev_lat + frac * (p[1] - prev_lat))
                lon.append(_wrap_lon(prev_lon + frac * dlon))
                alt.append(prev_alt + frac * (a_m - prev_alt))  # nan if either end lacks altitude
                gnd.append(prev_gnd and is_gnd)
                spd.append(float("nan"))
                hdg.append(float("nan"))
                interp.append(True)
                src.append("interpolated")
                calls.append(callsign)

        g = p[4]
        h = p[5]
        minute.append(m)
        lat.append(p[1])
        lon.append(p[2])
        alt.append(a_m)
        gnd.append(is_gnd)
        spd.append(g * KNOT_TO_MPS if g is not None else float("nan"))
        hdg.append(h if h is not None else float("nan"))
        interp.append(False)
        src.append(p[9] if len(p) > 9 and p[9] is not None else "unknown")
        calls.append(callsign)
        prev_m, prev_t, prev_lat, prev_lon, prev_alt, prev_gnd = m, t, p[1], p[2], a_m, is_gnd

    if not minute:
        return None
    # Samples before the first callsign was seen take the first one seen.
    first = next((c for c in calls if c), None)
    if first is not None:
        for i, c in enumerate(calls):
            if c:
                break
            calls[i] = first

    return {
        "icao": d["icao"].lower(),
        "registration": d.get("r"),
        "type_code": d.get("t"),
        "operator": d.get("ownOp"),
        "db_flags": int(d.get("dbFlags") or 0),
        "category": category,
        "minute": np.asarray(minute, dtype=np.int32),
        "lat": np.asarray(lat, dtype=np.float32),
        "lon": np.asarray(lon, dtype=np.float32),
        "alt_m": np.asarray(alt, dtype=np.float32),
        "on_ground": np.asarray(gnd, dtype=bool),
        "speed_mps": np.asarray(spd, dtype=np.float32),
        "heading_deg": np.asarray(hdg, dtype=np.float32),
        "interpolated": np.asarray(interp, dtype=bool),
        "pos_source": src,
        "callsign": calls,
        "jumps_dropped": jumps,
    }


def _dict_col(values: list, counts: np.ndarray, index_type: pa.DataType) -> pa.DictionaryArray:
    """Per-trace constants repeated per row, built as a dictionary array."""
    uniq: dict = {}
    codes = np.empty(len(values), dtype=np.int64)
    for i, v in enumerate(values):
        codes[i] = -1 if v is None else uniq.setdefault(v, len(uniq))
    rows = np.repeat(codes, counts)
    mask = rows < 0
    indices = pa.array(np.where(mask, 0, rows).astype(index_type.to_pandas_dtype()), mask=mask)
    return pa.DictionaryArray.from_arrays(indices, pa.array(list(uniq), pa.string()))


def _row_dict_col(values: list, index_type: pa.DataType) -> pa.DictionaryArray:
    """Per-row strings built as a dictionary array."""
    uniq: dict = {}
    codes = np.fromiter(
        (-1 if v is None else uniq.setdefault(v, len(uniq)) for v in values),
        dtype=np.int64, count=len(values),
    )
    mask = codes < 0
    indices = pa.array(np.where(mask, 0, codes).astype(index_type.to_pandas_dtype()), mask=mask)
    return pa.DictionaryArray.from_arrays(indices, pa.array(list(uniq), pa.string()))


def build_table(parsed: list[dict], day_start: int) -> pa.Table:
    """Assemble parsed traces into a TRACKS_AIR table."""
    counts = np.array([len(p["minute"]) for p in parsed], dtype=np.int64)
    cat = lambda k: np.concatenate([p[k] for p in parsed])  # noqa: E731
    minute = cat("minute")
    lat = cat("lat")
    lon = cat("lon")
    on_ground = cat("on_ground")
    n = len(minute)
    ts = pa.array(day_start + minute.astype(np.int64) * 60, pa.int64()).cast(pa.timestamp("s", tz="UTC"))
    speed = cat("speed_mps")
    heading = cat("heading_deg")
    alt = cat("alt_m")

    cols = {
        "ts": ts,
        "mode": pa.DictionaryArray.from_arrays(pa.array(np.zeros(n, np.int8)), pa.array(["air"])),
        "entity_id": _dict_col([p["icao"] for p in parsed], counts, pa.int32()),
        "lat": pa.array(lat),
        "lon": pa.array(lon),
        "speed_mps": pa.array(speed, mask=np.isnan(speed)),
        "heading_deg": pa.array(heading, mask=np.isnan(heading)),
        "moving": pa.array(~on_ground),
        "interpolated": pa.array(cat("interpolated")),
        "source": pa.DictionaryArray.from_arrays(pa.array(np.zeros(n, np.int8)), pa.array([SOURCE])),
        "alt_m": pa.array(alt, mask=np.isnan(alt)),
        "callsign": _row_dict_col([c for p in parsed for c in p["callsign"]], pa.int32()),
        "registration": _dict_col([p["registration"] for p in parsed], counts, pa.int32()),
        "type_code": _dict_col([p["type_code"] for p in parsed], counts, pa.int32()),
        "category": _dict_col([p["category"] for p in parsed], counts, pa.int8()),
        "operator": _dict_col([p["operator"] for p in parsed], counts, pa.int32()),
        "db_flags": pa.array(np.repeat(np.array([p["db_flags"] for p in parsed], np.uint8), counts)),
        "pos_source": _row_dict_col([s for p in parsed for s in p["pos_source"]], pa.int8()),
    }
    return pa.table(cols, schema=TRACKS_AIR)


def _process_batch(blobs: list[bytes], day_start: int, max_gap_s: int):
    parsed, errors = [], 0
    for b in blobs:
        try:
            p = parse_trace(b, day_start, max_gap_s)
        except Exception:  # corrupt member; count and move on
            errors += 1
            continue
        if p is not None:
            parsed.append(p)
    if not parsed:
        return None, errors, len(blobs), 0
    return build_table(parsed, day_start), errors, len(blobs), sum(p["jumps_dropped"] for p in parsed)


def ingest_stream(
    fileobj,
    day: dt.date,
    out_path: str,
    workers: int | None = None,
    max_gap_s: int = MAX_GAP_S,
    limit_files: int | None = None,
) -> dict:
    """Stream a day's tar from `fileobj` and write TRACKS_AIR rows to
    `out_path` as parquet. Returns run statistics."""
    day_start = int(dt.datetime(day.year, day.month, day.day, tzinfo=dt.timezone.utc).timestamp())
    workers = workers or os.cpu_count() or 1
    stats = {"files": 0, "errors": 0, "rows": 0, "aircraft": 0, "jumps_dropped": 0}
    writer = pq.ParquetWriter(out_path, TRACKS_AIR, **PARQUET_OPTS)
    t0 = time.time()

    def drain(fut):
        table, errors, nfiles, jumps = fut.result()
        stats["files"] += nfiles
        stats["errors"] += errors
        stats["jumps_dropped"] += jumps
        if table is not None:
            stats["rows"] += table.num_rows
            stats["aircraft"] += len(table.column("entity_id").chunk(0).dictionary)
            writer.write_table(table, row_group_size=250_000)

    try:
        ctx = multiprocessing.get_context("forkserver")
        with cf.ProcessPoolExecutor(max_workers=workers, mp_context=ctx) as pool:
            pending: set = set()
            batch: list[bytes] = []
            seen = 0
            for blob in iter_trace_blobs(fileobj):
                batch.append(blob)
                seen += 1
                if len(batch) >= BATCH_FILES:
                    pending.add(pool.submit(_process_batch, batch, day_start, max_gap_s))
                    batch = []
                    while len(pending) >= workers * 2:  # bound memory
                        done, pending = cf.wait(pending, return_when=cf.FIRST_COMPLETED)
                        for f in done:
                            drain(f)
                if limit_files and seen >= limit_files:
                    break
            if batch:
                pending.add(pool.submit(_process_batch, batch, day_start, max_gap_s))
            for f in cf.as_completed(pending):
                drain(f)
    finally:
        writer.close()
    stats["seconds"] = round(time.time() - t0, 1)
    return stats


def ingest_day(day: dt.date, out_path: str, instance: str = "prod-0", **kw) -> dict:
    urls = part_urls(day, instance)
    log.info("streaming %d parts for %s", len(urls), release_tag(day, instance))
    reader = io.BufferedReader(ChainedHTTPReader(urls), buffer_size=8 << 20)
    stats = ingest_stream(reader, day, out_path, **kw)
    stats["parts"] = len(urls)
    stats["bytes"] = reader.raw.bytes_read
    return stats
