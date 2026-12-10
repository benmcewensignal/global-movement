"""Flight paths for the globe.

tracks -> trips. Each aircraft's airborne minutes are split into fragments at
gaps longer than TRIP_GAP_S or a change of callsign. Fragments of one flight
that leave receiver range (an ocean crossing, say) are joined back into one
trip when the same aircraft reappears under the same callsign within
BRIDGE_MAX_S at a speed an aircraft could have flown (BRIDGE_SPEED_MPS). The
joining points follow the great circle and are flagged as inferred, so a
viewer can draw them differently from what receivers actually heard.

Observed fragments are simplified (Ramer-Douglas-Peucker, EPSILON_DEG). Every
kept point carries its minute of the day, so a viewer can animate trips.

Airliner-size aircraft (ADS-B categories A3 to A5) and everything else are
packed into separate files. pack() writes the GMT3 binary:

    "GMT3"                        magic
    uint32 header_len, header     UTF-8 JSON: counts, scales, string tables
    then, each 4-byte aligned, little-endian:
    uint16 trip_len[n_trips]      points per trip; trips are stored in order
    uint32 trip_callsign[n_trips] index into header.callsigns (0 = none)
    uint16 trip_type[n_trips]     index into header.types (0 = none)
    lon[n_points]                 lon * 32767 / 180 as int16 deltas
    lat[n_points]                 lat * 32767 / 90 as int16 deltas
    uint8 alt[n_points]           bits 0-6: altitude in hundreds of metres
                                  (0 to 12.7 km); bit 7: inferred point
    minute[n_points]              minute of the UTC day as uint16 deltas

Deltas restart at each trip's first point, wrap in 16 bits, and are stored
as a plane of low bytes followed by a plane of high bytes. pack_json() wraps
the gzipped binary in JSON as base64 for web hosts that only serve JSON.
"""

from __future__ import annotations

import base64
import datetime as dt
import gzip
import json
import math
import struct

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
from simplification.cutil import simplify_coords_idx

from movement.schema import LARGE_AIR_CATEGORIES

TRIP_GAP_S = 600
MAX_SPEED_MPS = 400.0
MIN_POINTS = 3
EPSILON_DEG = 0.1  # about 10 km; below a pixel at globe scale
BRIDGE_MAX_S = 14 * 3600
BRIDGE_SPEED_MPS = (120.0, 320.0)
BRIDGE_STEP_S = 1800
MAX_SPAN_S = 1800  # never more than 30 minutes between kept points, so a viewer
                   # drawing straight segments in 3D stays close to the curve
INFERRED_BIT = 0x80
MAGIC = b"GMT3"
LON_SCALE = 32767 / 180
LAT_SCALE = 32767 / 90
EARTH_R = 6_371_000.0
ARRAYS = [("trip_len", "<u2", "trips"), ("trip_callsign", "<u4", "trips"), ("trip_type", "<u2", "trips"),
          ("lon", "<i2", "points"), ("lat", "<i2", "points"), ("alt", "u1", "points"), ("minute", "<u2", "points")]


def _codes(col: pa.ChunkedArray) -> tuple[np.ndarray, list]:
    """Global integer codes for a dictionary column (-1 for null) and its values."""
    if not col.num_chunks:
        return np.empty(0, dtype=np.int32), []
    values = col.chunk(0).dictionary.to_pylist()
    codes = np.concatenate([pc.fill_null(c.indices, -1).to_numpy().astype(np.int32) for c in col.chunks])
    return codes, values


def segment(tracks: pa.Table, gap_s: int = TRIP_GAP_S) -> dict:
    """Airborne samples ordered by aircraft and time, split into fragments.

    Integer codes throughout, so a full day fits in modest memory.
    """
    t = tracks.select([c for c in ("entity_id", "ts", "lat", "lon", "alt_m", "moving", "category",
                                    "callsign", "type_code") if c in tracks.column_names]).unify_dictionaries()
    ent, _ = _codes(t.column("entity_id"))
    cs, cs_vals = _codes(t.column("callsign"))
    cat, cat_vals = _codes(t.column("category"))
    ty, ty_vals = _codes(t.column("type_code"))
    s = t.column("ts").cast(pa.timestamp("s", tz="UTC")).cast(pa.int64()).to_numpy()
    moving = pc.fill_null(t.column("moving"), False).to_numpy(zero_copy_only=False)
    order = np.lexsort((s, ent))
    order = order[moving[order]]
    e, s, cs = ent[order], s[order], cs[order]
    n = len(order)
    lat = t.column("lat").to_numpy()[order].astype(np.float64)
    lon = t.column("lon").to_numpy()[order].astype(np.float64)
    brk = np.ones(n, dtype=bool)
    if n > 1:
        # also break wherever consecutive positions imply an impossible speed,
        # so a viewer never draws a straight line across a spoofed jump
        dlat = np.diff(lat)
        dlon = (np.diff(lon) + 180.0) % 360.0 - 180.0
        dist = np.hypot(dlat, dlon * np.cos(np.radians(0.5 * (lat[1:] + lat[:-1])))) * 111_195.0
        # sample times are minute buckets, so two samples a minute apart can be
        # up to two minutes apart in reality: allow for it
        jump = (dist > 5000.0) & (dist > MAX_SPEED_MPS * (np.diff(s) + 60))
        brk[1:] = (e[1:] != e[:-1]) | (s[1:] - s[:-1] > gap_s) | (cs[1:] != cs[:-1]) | jump
    starts = np.flatnonzero(brk)
    alt = pc.fill_null(t.column("alt_m"), float("nan")).to_numpy() if "alt_m" in t.column_names else None
    return {
        "e": e, "s": s, "cs": cs, "starts": starts, "ends": np.append(starts[1:], n),
        "lat": lat,
        "lon": lon,
        "alt": alt[order].astype(np.float64) if alt is not None else np.full(n, np.nan),
        "cat": cat[order], "cat_vals": cat_vals,
        "ty": ty[order], "ty_vals": ty_vals, "cs_vals": cs_vals,
    }


def _unit(lat: float, lon: float) -> np.ndarray:
    la, lo = math.radians(lat), math.radians(lon)
    return np.array([math.cos(la) * math.cos(lo), math.cos(la) * math.sin(lo), math.sin(la)])


def great_circle(lat1, lon1, lat2, lon2, fractions) -> tuple[np.ndarray, np.ndarray, float]:
    """Points along the great circle at the given fractions, and its length in metres."""
    p, q = _unit(lat1, lon1), _unit(lat2, lon2)
    w = math.acos(max(-1.0, min(1.0, float(p @ q))))
    f = np.asarray(fractions, dtype=np.float64)
    if w < 1e-9:
        pts = np.repeat(p[None, :], len(f), axis=0)
    else:
        pts = (np.sin((1 - f) * w)[:, None] * p + np.sin(f * w)[:, None] * q) / math.sin(w)
    lat = np.degrees(np.arcsin(np.clip(pts[:, 2], -1, 1)))
    lon = np.degrees(np.arctan2(pts[:, 1], pts[:, 0]))
    return lat, lon, w * EARTH_R


def _can_bridge(g: dict, a0: int, b0: int, a1: int) -> bool:
    """Fragment [a0, b0) followed by the fragment starting at a1."""
    if g["e"][a0] != g["e"][a1] or g["cs"][a0] < 0 or g["cs"][a0] != g["cs"][a1]:
        return False
    gap = g["s"][a1] - g["s"][b0 - 1]
    if not TRIP_GAP_S < gap <= BRIDGE_MAX_S:
        return False
    _, _, dist = great_circle(g["lat"][b0 - 1], g["lon"][b0 - 1], g["lat"][a1], g["lon"][a1], [0.0])
    return BRIDGE_SPEED_MPS[0] <= dist / gap <= BRIDGE_SPEED_MPS[1]


def _densify(idx: np.ndarray, s: np.ndarray, max_span: int = MAX_SPAN_S) -> np.ndarray:
    """Add back samples so no two kept points are more than max_span seconds apart."""
    spans = np.diff(s[idx])
    if not len(spans) or spans.max() <= max_span:
        return idx
    pieces = [idx[:1]]
    for i0, i1, span in zip(idx[:-1], idx[1:], spans):
        if span > max_span:
            pieces.append(np.round(np.linspace(i0, i1, int(span // max_span) + 2)[1:-1]).astype(np.int64))
        pieces.append(np.array([i1], dtype=np.int64))
    return np.unique(np.concatenate(pieces))


def build(tracks: pa.Table, day: dt.date, epsilon: float = EPSILON_DEG) -> dict:
    """Trips for each class: {"large": {...}, "other": {...}, "stats": {...}}."""
    g = segment(tracks)
    day_start = int(dt.datetime(day.year, day.month, day.day, tzinfo=dt.timezone.utc).timestamp())
    s, lat, lon, alt = g["s"], g["lat"], g["lon"], g["alt"]
    starts, ends = g["starts"].tolist(), g["ends"].tolist()
    large_codes = {i for i, v in enumerate(g["cat_vals"]) if v in LARGE_AIR_CATEGORIES}

    # chain fragments of the same flight
    chains: list[list[int]] = []
    for k in range(len(starts)):
        if chains and _can_bridge(g, starts[chains[-1][-1]], ends[chains[-1][-1]], starts[k]):
            chains[-1].append(k)
        else:
            chains.append([k])

    out = {c: {"callsigns": {"": 0}, "types": {"": 0}, "trip_len": [], "trip_callsign": [], "trip_type": [],
               "lon": [], "lat": [], "alt": [], "minute": [], "inferred": []} for c in ("large", "other")}
    bridges = 0
    for chain in chains:
        if sum(ends[k] - starts[k] for k in chain) < MIN_POINTS:
            continue
        a_first = starts[chain[0]]
        o = out["large" if g["cat"][a_first] in large_codes else "other"]
        p_lat, p_lon, p_alt, p_min, p_inf = [], [], [], [], []
        for j, k in enumerate(chain):
            a, b = starts[k], ends[k]
            if j:  # great-circle points across the gap from the previous fragment
                pa_ = ends[chain[j - 1]] - 1
                gap = s[a] - s[pa_]
                steps = max(1, int(math.ceil(gap / BRIDGE_STEP_S)))
                fr = np.arange(1, steps) / steps
                if len(fr):
                    blat, blon, _ = great_circle(lat[pa_], lon[pa_], lat[a], lon[a], fr)
                    a0 = alt[pa_] if not math.isnan(alt[pa_]) else alt[a]
                    a1 = alt[a] if not math.isnan(alt[a]) else a0
                    p_lat += blat.tolist()
                    p_lon += blon.tolist()
                    p_alt += (a0 + fr * (a1 - a0)).tolist()
                    p_min += ((s[pa_] + fr * gap - day_start) / 60).tolist()
                    p_inf += [True] * len(fr)
                bridges += 1
            lo = np.degrees(np.unwrap(np.radians(lon[a:b])))
            if b - a >= 3:
                idx = np.asarray(simplify_coords_idx(np.column_stack([lo, lat[a:b]]), epsilon), dtype=np.int64)
                idx = _densify(idx, s[a:b])
            else:
                idx = np.arange(b - a)
            sel = a + idx
            p_lat += lat[sel].tolist()
            p_lon += lon[sel].tolist()
            p_alt += alt[sel].tolist()
            p_min += ((s[sel] - day_start) / 60).tolist()
            p_inf += [False] * len(sel)
        # fill missing altitudes from the previous point of the trip
        for i, v in enumerate(p_alt):
            if math.isnan(v):
                p_alt[i] = p_alt[i - 1] if i else 0.0
        c = g["cs"][a_first]
        t = g["ty"][a_first]
        o["trip_len"].append(len(p_lat))
        o["trip_callsign"].append(o["callsigns"].setdefault(g["cs_vals"][c] if c >= 0 else "", len(o["callsigns"])))
        o["trip_type"].append(o["types"].setdefault(g["ty_vals"][t] if t >= 0 else "", len(o["types"])))
        o["lat"] += p_lat
        o["lon"] += p_lon
        o["alt"] += p_alt
        o["minute"] += p_min
        o["inferred"] += p_inf

    result = {"stats": {"airborne_samples": int(len(s)), "fragments": len(starts), "bridges": bridges}}
    for name, o in out.items():
        alt_units = np.clip(np.round(np.asarray(o["alt"], dtype=np.float64) / 100), 0, 127).astype(np.uint8)
        alt_units |= np.where(np.asarray(o["inferred"], dtype=bool), INFERRED_BIT, 0).astype(np.uint8)
        packed = _dedupe({
            "trip_len": np.asarray(o["trip_len"], dtype=np.int64),
            "trip_callsign": np.asarray(o["trip_callsign"], dtype=np.uint32),
            "trip_type": np.asarray(o["trip_type"], dtype=np.uint16),
            "lon": np.round(np.asarray(o["lon"], dtype=np.float64) * LON_SCALE).astype(np.int16),
            "lat": np.round(np.asarray(o["lat"], dtype=np.float64) * LAT_SCALE).astype(np.int16),
            "alt": alt_units,
            "minute": np.clip(np.floor(np.asarray(o["minute"], dtype=np.float64)), 0, 1439).astype(np.uint16),
        })
        packed["trip_len"] = packed["trip_len"].astype(np.uint16)
        packed.update({
            "n_trips": int(len(packed["trip_len"])),
            "callsigns": list(o["callsigns"]),
            "types": list(o["types"]),
            "inferred_points": int(np.sum((packed["alt"] & INFERRED_BIT) > 0)),
        })
        result[name] = packed
    return result


def _dedupe(p: dict) -> dict:
    """Drop points that repeat the previous point's rounded position within a
    trip (a hovering helicopter, a frozen position report), then trips left
    with fewer than two points. Line renderers draw spikes at repeated points."""
    lens = p["trip_len"]
    if not len(lens):
        return p
    tid = np.repeat(np.arange(len(lens)), lens)
    keep = np.ones(len(tid), dtype=bool)
    keep[1:] = ~((tid[1:] == tid[:-1]) & (p["lon"][1:] == p["lon"][:-1]) & (p["lat"][1:] == p["lat"][:-1]))
    new_len = np.bincount(tid[keep], minlength=len(lens))
    keep &= new_len[tid] >= 2
    trips_kept = new_len >= 2
    out = {k: p[k][keep] for k in ("lon", "lat", "alt", "minute")}
    out["trip_len"] = new_len[trips_kept]
    out["trip_callsign"] = p["trip_callsign"][trips_kept]
    out["trip_type"] = p["trip_type"][trips_kept]
    return out


def pack(trips: dict, day: dt.date, source: str, cls: str) -> bytes:
    """GMT3 binary: header, trip tables, then per-point arrays delta-encoded
    within each trip and split into byte planes, which gzip compresses well."""
    header = {
        "version": 3,
        "date": day.isoformat(),
        "class": cls,
        "source": source,
        "license": "Data: adsb.lol globe_history, Open Database License (ODbL) 1.0",
        "n_trips": trips["n_trips"],
        "n_points": int(len(trips["lon"])),
        "inferred_points": trips["inferred_points"],
        "lon_scale": LON_SCALE,
        "lat_scale": LAT_SCALE,
        "alt_unit_m": 100,
        "inferred_bit": INFERRED_BIT,
        "epsilon_deg": EPSILON_DEG,
        "trip_gap_s": TRIP_GAP_S,
        "arrays": [a[0] for a in ARRAYS],
        "encoding": "lon, lat, minute: 16-bit deltas within each trip (first point absolute, "
                    "wrapping), stored as low-byte then high-byte planes",
        "callsigns": trips["callsigns"],
        "types": trips["types"],
    }
    lens = np.asarray(trips["trip_len"], dtype=np.int64)
    first = np.concatenate([[0], np.cumsum(lens)[:-1]]).astype(np.int64)

    def planes(a: np.ndarray, dtype: str) -> bytes:
        v = np.asarray(a).astype(dtype)
        d = np.empty_like(v)
        d[0:1] = v[0:1]
        d[1:] = v[1:] - v[:-1]  # wraps in 16 bits
        d[first[first < len(v)]] = v[first[first < len(v)]]
        b = d.astype(dtype).view(np.uint8).reshape(-1, 2)
        return b[:, 0].tobytes() + b[:, 1].tobytes()

    hb = json.dumps(header, separators=(",", ":")).encode()
    out = bytearray(MAGIC + struct.pack("<I", len(hb)) + hb)
    chunks = [
        np.asarray(trips["trip_len"]).astype("<u2").tobytes(),
        np.asarray(trips["trip_callsign"]).astype("<u4").tobytes(),
        np.asarray(trips["trip_type"]).astype("<u2").tobytes(),
        planes(trips["lon"], "<i2"),
        planes(trips["lat"], "<i2"),
        np.asarray(trips["alt"]).astype("u1").tobytes(),
        planes(trips["minute"], "<u2"),
    ]
    for c in chunks:
        while len(out) % 4:
            out.append(0)
        out += c
    return bytes(out)


def pack_json(trips: dict, day: dt.date, source: str, cls: str) -> str:
    """The binary, gzipped and base64-encoded in a small JSON wrapper, because
    web hosts that serve JSON don't always serve arbitrary binary files."""
    gz = gzip.compress(pack(trips, day, source, cls), compresslevel=9, mtime=0)
    return json.dumps({"format": "GMT3", "encoding": "gzip+base64", "data": base64.b64encode(gz).decode()},
                      separators=(",", ":"))


def unpack(buf: bytes) -> dict:
    """Inverse of pack, for tests and analysis."""
    if buf[:4] != MAGIC:
        raise ValueError("not a GMT3 trips file")
    (hl,) = struct.unpack("<I", buf[4:8])
    header = json.loads(buf[8:8 + hl])
    off = 8 + hl
    nt, npt = header["n_trips"], header["n_points"]
    out = {"header": header}

    def take(dtype: str, count: int) -> np.ndarray:
        nonlocal off
        off += (-off) % 4
        a = np.frombuffer(buf, dtype=dtype, count=count, offset=off)
        off += a.nbytes
        return a

    out["trip_len"] = take("<u2", nt)
    out["trip_callsign"] = take("<u4", nt)
    out["trip_type"] = take("<u2", nt)
    first = np.concatenate([[0], np.cumsum(out["trip_len"].astype(np.int64))[:-1]])
    tid = np.repeat(np.arange(nt), out["trip_len"].astype(np.int64))

    def undelta(dtype: str) -> np.ndarray:
        raw = take("u1", 2 * npt)
        d = np.empty((npt, 2), dtype=np.uint8)
        d[:, 0], d[:, 1] = raw[:npt], raw[npt:]
        d = d.reshape(-1).view(dtype).astype(np.int64)
        c = np.cumsum(d)
        base = np.where(first > 0, c[first - 1], 0) if npt else c
        v = c - base[tid]
        return v.astype(np.int64).astype(np.uint16).view(dtype) if dtype.endswith("i2") else v.astype(np.uint16)

    out["lon"] = undelta("<i2")
    out["lat"] = undelta("<i2")
    out["alt"] = take("u1", npt)
    out["minute"] = undelta("<u2")
    return out


def unpack_json(text: str) -> dict:
    w = json.loads(text)
    if w.get("format") != "GMT3":
        raise ValueError("not a GMT3 trips file")
    return unpack(gzip.decompress(base64.b64decode(w["data"])))
