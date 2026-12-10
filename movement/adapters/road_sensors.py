"""Road adapter: open government road-sensor feeds that need no key.

Each source gives flows (vehicles per hour) and usually speeds at fixed
measuring sites. A sweep reads every source once and returns one row per
site: its position, the end of its measurement window, total flow, heavy
vehicle flow where the source splits by length or class, and flow-weighted
mean speed. Sources and what they measure:

  nl-ndw          Netherlands, NDW DATEX II v3, per lane and length class, 1 min
  be-vl-miv       Flanders, Meten-in-Vlaanderen loops, per lane, 5 classes, 1 min
  fr-dir          France, national roads run by the state (DIR), 6 min
  fi-digitraffic  Finland, TMS stations, both directions, 5 min
  no-vegvesen     Norway, Statens vegvesen, hourly volumes by length range
  hk-td           Hong Kong, Transport Department detectors, per lane, 30 s
  us-mn-iris      Minneapolis-St Paul freeway stations (MnDOT IRIS), 30 s

Only Finland (CC BY 4.0) and Norway (NLOD) are published site by site; the
others are open portals whose exact licence terms aren't recorded here, so
they appear only as per-cell sums.
"""

from __future__ import annotations

import concurrent.futures as cf
import csv
import datetime as dt
import gzip
import io
import json
import logging
import math
import re
import time
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET

import pyarrow as pa

log = logging.getLogger(__name__)

UA = "global-movement/0.1 (+https://github.com/benmcewensignal/global-movement)"
MPH_TO_KMH = 1.609344
HEAVY_M = 5.6  # vehicles longer than this count as heavy (lorries, buses)

OBS = pa.schema([
    pa.field("sweep_ts", pa.timestamp("s", tz="UTC"), nullable=False),
    pa.field("source", pa.string(), nullable=False),
    pa.field("site_id", pa.string(), nullable=False),
    pa.field("lat", pa.float32(), nullable=False),
    pa.field("lon", pa.float32(), nullable=False),
    pa.field("measured_ts", pa.timestamp("s", tz="UTC"), nullable=False),
    pa.field("period_s", pa.int32(), nullable=False),
    pa.field("flow_veh_h", pa.float32(), nullable=False),
    pa.field("heavy_veh_h", pa.float32()),
    pa.field("speed_kmh", pa.float32()),
    pa.field("lanes", pa.int16()),
])

SOURCES = {
    "nl-ndw": {"name": "Netherlands (NDW)", "licence": "counts", "max_age_s": 1800,
               "attribution": "Nationaal Dataportaal Wegverkeer (NDW), open data"},
    "be-vl-miv": {"name": "Flanders (Meten in Vlaanderen)", "licence": "counts", "max_age_s": 1800,
                  "attribution": "Agentschap Wegen en Verkeer / Vlaams Verkeerscentrum, open data"},
    "fr-dir": {"name": "France, state-run national roads (DIR)", "licence": "counts", "max_age_s": 2400,
               "attribution": "Bison Futé / Directions interdépartementales des routes, open data"},
    "fi-digitraffic": {"name": "Finland (Digitraffic TMS)", "licence": "open", "max_age_s": 1800,
                       "attribution": "Source: Fintraffic / digitraffic.fi, license CC 4.0 BY"},
    "no-vegvesen": {"name": "Norway (Statens vegvesen)", "licence": "open", "max_age_s": 3 * 3600,
                    "attribution": "Contains data under the Norwegian licence for Open Government data (NLOD) "
                                   "distributed by Statens vegvesen"},
    "hk-td": {"name": "Hong Kong (Transport Department)", "licence": "counts", "max_age_s": 1800,
              "attribution": "Transport Department, Hong Kong SAR Government, via DATA.GOV.HK"},
    "us-mn-iris": {"name": "Minneapolis-St Paul freeways (MnDOT)", "licence": "counts", "max_age_s": 1800,
                   "attribution": "Minnesota Department of Transportation (MnDOT), IRIS"},
}


# ---------------------------------------------------------------- helpers

def get(url: str, headers: dict | None = None, body: bytes | None = None, timeout: int = 90,
        retries: int = 2) -> bytes:
    for attempt in range(retries + 1):
        try:
            req = urllib.request.Request(url, data=body, method="POST" if body else "GET",
                                         headers={"User-Agent": UA, "Accept-Encoding": "gzip", **(headers or {})})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                raw = r.read()
            return gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw
        except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
            code = getattr(e, "code", None)
            if attempt < retries and (code is None or code in (429, 500, 502, 503, 504)):
                time.sleep(5 * (attempt + 1))
                continue
            raise
    raise RuntimeError("unreachable")


def _local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _ts(s: str | None) -> int | None:
    if not s:
        return None
    s = s.strip().replace("Z", "+00:00")
    m = re.match(r"^(.*[.:]\d{2})(\.\d+)?([+-]\d{2}):?(\d{2})$", s)
    if m:  # trim fractional seconds of any length; Python wants at most 6 digits
        s = f"{m.group(1)}{m.group(3)}:{m.group(4)}"
    try:
        d = dt.datetime.fromisoformat(s)
    except ValueError:
        return None
    if d.tzinfo is None:
        return None
    return int(d.timestamp())


def _num(s, cast=float):
    try:
        return cast(str(s).strip().replace(",", "."))
    except (TypeError, ValueError):
        return None


def site(source, site_id, lat, lon, measured_ts, period_s, flow, heavy=None, speed=None, lanes=None) -> dict:
    return {"source": source, "site_id": str(site_id), "lat": lat, "lon": lon, "measured_ts": measured_ts,
            "period_s": period_s, "flow_veh_h": flow, "heavy_veh_h": heavy, "speed_kmh": speed, "lanes": lanes}


def weighted_speed(pairs) -> float | None:
    """Flow-weighted mean of (speed, flow) pairs with a valid speed and flow > 0."""
    num = den = 0.0
    for s, f in pairs:
        if s is not None and f and f > 0 and 0 < s < 250:
            num += s * f
            den += f
    return num / den if den else None


# ---------------------------------------------------------------- Netherlands, NDW (DATEX II v3)

NDW_DATA = "https://opendata.ndw.nu/snelheden_en_intensiteiten_meetgegevens.xml.gz"
NDW_SITES = "https://opendata.ndw.nu/snelheden_en_intensiteiten_configuratie_meetlocaties.xml.gz"


def ndw_sites(xml: bytes) -> dict:
    """site id -> {lat, lon, lanes, idx: {index: (kind, vehicle, lane)}} where
    kind is 'flow' or 'speed' and vehicle is 'any' or (min_len, max_len)."""
    sites = {}
    for _, el in ET.iterparse(io.BytesIO(xml), events=("end",)):
        if _local(el.tag) != "measurementSite":
            continue
        sid = el.get("id")
        rec = {"lat": None, "lon": None, "lanes": None, "idx": {}}
        for ch in el.iter():
            t = _local(ch.tag)
            if t == "latitude" and rec["lat"] is None:
                rec["lat"] = _num(ch.text)
            elif t == "longitude" and rec["lon"] is None:
                rec["lon"] = _num(ch.text)
            elif t == "measurementSiteNumberOfLanes":
                rec["lanes"] = _num(ch.text, int)
        for msc in el:
            if _local(msc.tag) != "measurementSpecificCharacteristics":
                continue
            index = msc.get("index")
            kind, vehicle, lane, lo, hi = None, None, None, 0.0, math.inf
            for ch in msc.iter():
                t = _local(ch.tag)
                if t == "specificMeasurementValueType":
                    kind = {"trafficFlow": "flow", "trafficSpeed": "speed"}.get((ch.text or "").strip())
                elif t == "vehicleType" and (ch.text or "").strip() == "anyVehicle":
                    vehicle = "any"
                elif t == "laneNumber":
                    lane = _num(ch.text, int)
                elif t == "lengthCharacteristic":
                    op = val = None
                    for g in ch:
                        if _local(g.tag) == "comparisonOperator":
                            op = (g.text or "").strip()
                        elif _local(g.tag) == "vehicleLength":
                            val = _num(g.text)
                    if val is not None and op:
                        if op.startswith("greater"):
                            lo = val
                        elif op.startswith("less"):
                            hi = val
            if vehicle is None and (lo > 0 or hi < math.inf):
                vehicle = (lo, hi)
            if kind and vehicle is not None:
                rec["idx"][index] = (kind, vehicle, lane)
        if rec["lat"] is not None and rec["lon"] is not None:
            sites[sid] = rec
        el.clear()
    return sites


def ndw_parse(xml: bytes, sites: dict, source: str = "nl-ndw") -> list[dict]:
    out = []
    pub_ts = None
    for _, el in ET.iterparse(io.BytesIO(xml), events=("end",)):
        t = _local(el.tag)
        if t == "publicationTime" and pub_ts is None:
            pub_ts = _ts(el.text)
        if t != "siteMeasurements":
            continue
        sid, mts, values = None, None, {}
        for ch in el:
            ct = _local(ch.tag)
            if ct == "measurementSiteReference":
                sid = ch.get("id")
            elif ct == "measurementTimeDefault":
                mts = _ts(ch.text)
            elif ct == "physicalQuantity":
                index = ch.get("index")
                for g in ch.iter():
                    gt = _local(g.tag)
                    if gt in ("vehicleFlowRate", "speed"):
                        values[index] = _num(g.text)
        el.clear()
        meta = sites.get(sid)
        if not meta:
            continue
        any_flow, cls_flow, speeds, heavy, heavy_known = {}, {}, [], 0.0, False
        for index, v in values.items():
            spec = meta["idx"].get(index)
            if not spec or v is None or v < 0:
                continue
            kind, vehicle, lane = spec
            if kind == "flow":
                if vehicle == "any":
                    any_flow[lane] = any_flow.get(lane, 0.0) + v
                else:
                    cls_flow[(lane, vehicle)] = v
                    if vehicle[0] >= HEAVY_M:
                        heavy += v
                        heavy_known = True
        for index, v in values.items():
            spec = meta["idx"].get(index)
            if spec and spec[0] == "speed" and v is not None and v > 0:
                kind, vehicle, lane = spec
                f = any_flow.get(lane) if vehicle == "any" else cls_flow.get((lane, vehicle))
                speeds.append((v, f))
        flow = sum(any_flow.values()) if any_flow else (sum(cls_flow.values()) if cls_flow else None)
        if flow is None:
            continue
        out.append(site(source, sid, meta["lat"], meta["lon"], mts or pub_ts, 60, flow,
                        heavy if heavy_known else None, weighted_speed(speeds), meta["lanes"]))
    return out


def fetch_ndw() -> list[dict]:
    return ndw_parse(get(NDW_DATA), ndw_sites(get(NDW_SITES)))


# ---------------------------------------------------------------- Flanders, MIV

MIV_DATA = "http://miv.opendata.belfla.be/miv/verkeersdata"
MIV_CONFIG = "http://miv.opendata.belfla.be/miv/configuratie/xml"
MIV_HEAVY_CLASSES = {"4", "5"}  # lorries and buses; lorries with trailers or semi-trailers


def miv_config(xml: bytes) -> dict:
    """lane detector id -> (location id, lat, lon)."""
    out = {}
    for _, el in ET.iterparse(io.BytesIO(xml), events=("end",)):
        if el.tag != "meetpunt":
            continue
        uid = el.get("unieke_id")
        loc = (el.findtext("Ident_8") or el.findtext("beschrijvende_id") or uid).strip()
        lat, lon = _num(el.findtext("breedtegraad_EPSG_4326")), _num(el.findtext("lengtegraad_EPSG_4326"))
        if uid and lat and lon:
            out[uid] = (loc, lat, lon)
        el.clear()
    return out


def miv_parse(xml: bytes, config: dict, source: str = "be-vl-miv") -> list[dict]:
    acc: dict[str, dict] = {}
    for _, el in ET.iterparse(io.BytesIO(xml), events=("end",)):
        if el.tag != "meetpunt":
            continue
        uid = el.get("unieke_id")
        ok = (el.findtext("beschikbaar") or "").strip() == "1" and (el.findtext("defect") or "").strip() == "0"
        mts = _ts(el.findtext("tijd_waarneming"))
        if ok and uid in config and mts:
            loc, lat, lon = config[uid]
            a = acc.setdefault(loc, {"lat": lat, "lon": lon, "ts": mts, "flow": 0.0, "heavy": 0.0, "sp": [],
                                     "lanes": 0})
            a["ts"] = max(a["ts"], mts)
            a["lanes"] += 1
            for md in el.findall("meetdata"):
                n = _num(md.findtext("verkeersintensiteit"))
                if n is None or n < 0:
                    continue
                per_h = n * 60.0  # counts are per minute
                a["flow"] += per_h
                if md.get("klasse_id") in MIV_HEAVY_CLASSES:
                    a["heavy"] += per_h
                a["sp"].append((_num(md.findtext("voertuigsnelheid_rekenkundig")), per_h))
        el.clear()
    return [site(source, loc, a["lat"], a["lon"], a["ts"], 60, a["flow"], a["heavy"], weighted_speed(a["sp"]),
                 a["lanes"]) for loc, a in acc.items()]


def fetch_miv() -> list[dict]:
    return miv_parse(get(MIV_DATA), miv_config(get(MIV_CONFIG)))


# ---------------------------------------------------------------- France, DIR (DATEX II v2) + Lambert-93

FR_DATA = "https://tipi.bison-fute.gouv.fr/bison-fute-ouvert/publicationsDIR/QTV-DIR/qtvDir.xml"
FR_REF = "https://tipi.bison-fute.gouv.fr/bison-fute-ouvert/publicationsDIR/QTV-DIR/refDir.csv"


def lambert93_to_wgs84(x: float, y: float) -> tuple[float, float]:
    """EPSG:2154 -> (lat, lon), inverse Lambert conformal conic on GRS80."""
    a, f = 6378137.0, 1 / 298.257222101
    e = math.sqrt(2 * f - f * f)
    lat1, lat2, lat0, lon0 = map(math.radians, (49.0, 44.0, 46.5, 3.0))
    x0, y0 = 700000.0, 6600000.0

    def m(p):
        return math.cos(p) / math.sqrt(1 - (e * math.sin(p)) ** 2)

    def t(p):
        return math.tan(math.pi / 4 - p / 2) / ((1 - e * math.sin(p)) / (1 + e * math.sin(p))) ** (e / 2)

    n = (math.log(m(lat1)) - math.log(m(lat2))) / (math.log(t(lat1)) - math.log(t(lat2)))
    F = m(lat1) / (n * t(lat1) ** n)
    r0 = a * F * t(lat0) ** n
    dx, dy = x - x0, r0 - (y - y0)
    r = math.copysign(math.hypot(dx, dy), n)
    theta = math.atan2(dx, dy)
    tt = (r / (a * F)) ** (1 / n)
    lat = math.pi / 2 - 2 * math.atan(tt)
    for _ in range(10):
        lat = math.pi / 2 - 2 * math.atan(tt * ((1 - e * math.sin(lat)) / (1 + e * math.sin(lat))) ** (e / 2))
    return math.degrees(lat), math.degrees(theta / n + lon0)


def fr_ref(text: str) -> dict:
    """site code -> (lat, lon) for the sites that give Lambert-93 coordinates.
    Data rows have one field fewer than the header, so the coordinates are
    read from the end of each row: x_deb, y_deb, x_fin, y_fin, code_traficolor."""
    out = {}
    rows = csv.reader(io.StringIO(text), delimiter=";")
    next(rows, None)
    for r in rows:
        if len(r) < 6:
            continue
        x, y = _num(r[-5]), _num(r[-4])
        if x and y and 0 < x < 1.3e6 and 6.0e6 < y < 7.2e6:
            out[r[0].strip()] = lambert93_to_wgs84(x, y)
    return out


def datex2_v2_parse(xml: bytes, places: dict, source: str, period_s: int) -> list[dict]:
    out = []
    for _, el in ET.iterparse(io.BytesIO(xml), events=("end",)):
        if _local(el.tag) != "siteMeasurements":
            continue
        sid, mts, flow, speed = None, None, None, None
        for ch in el.iter():
            t = _local(ch.tag)
            if t == "measurementSiteReference":
                sid = ch.get("id")
            elif t == "measurementTimeDefault":
                mts = _ts(ch.text)
            elif t == "vehicleFlowRate":
                v = _num(ch.text)
                flow = v if v is not None and v >= 0 else flow
            elif t == "speed":
                v = _num(ch.text)
                speed = v if v is not None and 0 < v < 250 else speed
        el.clear()
        if sid in places and flow is not None and mts:
            lat, lon = places[sid]
            out.append(site(source, sid, lat, lon, mts, period_s, flow, None, speed if flow else None))
    return out


def fetch_fr() -> list[dict]:
    places = fr_ref(get(FR_REF).decode("utf-8", "replace"))
    return datex2_v2_parse(get(FR_DATA), places, "fr-dir", 360)


# ---------------------------------------------------------------- Finland, Digitraffic TMS

FI_DATA = "https://tie.digitraffic.fi/api/tms/v1/stations/data"
FI_STATIONS = "https://tie.digitraffic.fi/api/tms/v1/stations"
FI_HEADERS = {"Digitraffic-User": "global-movement"}


def fi_parse(data: dict, stations: dict, source: str = "fi-digitraffic") -> list[dict]:
    where = {}
    for f in stations.get("features", []):
        c = (f.get("geometry") or {}).get("coordinates") or []
        if len(c) >= 2:
            where[f["id"]] = (c[1], c[0])
    out = []
    for st in data.get("stations", []):
        if st.get("id") not in where:
            continue
        vals = {v["name"]: v for v in st.get("sensorValues", [])}
        flows, speeds, ends = [], [], []
        for d in ("1", "2"):
            # most stations report the sliding 5-minute sensors; some only the fixed ones
            f = vals.get(f"OHITUKSET_5MIN_LIUKUVA_SUUNTA{d}") or vals.get(f"OHITUKSET_5MIN_KIINTEA_SUUNTA{d}")
            s = vals.get(f"KESKINOPEUS_5MIN_LIUKUVA_SUUNTA{d}") or vals.get(f"KESKINOPEUS_5MIN_KIINTEA_SUUNTA{d}")
            if f and f.get("value") is not None:
                flows.append(f["value"])
                ends.append(_ts(f.get("timeWindowEnd") or f.get("measuredTime")))
                speeds.append(((s or {}).get("value"), f["value"]))
        ends = [e for e in ends if e]
        if not flows or not ends:
            continue
        lat, lon = where[st["id"]]
        out.append(site(source, st["id"], lat, lon, max(ends), 300, float(sum(flows)), None,
                        weighted_speed(speeds)))
    return out


def fetch_fi() -> list[dict]:
    return fi_parse(json.loads(get(FI_DATA, FI_HEADERS)), json.loads(get(FI_STATIONS, FI_HEADERS)))


# ---------------------------------------------------------------- Norway, Statens vegvesen trafikkdata

NO_API = "https://trafikkdata-api.atlas.vegvesen.no/"
NO_POINTS_Q = ("{ trafficRegistrationPoints { id trafficRegistrationType registrationFrequency "
               "location { coordinates { latLon { lat lon } } } dataTimeSpan { latestData { volumeByHour } } } }")
NO_BATCH = 40


def no_current_points(doc: dict, now: int, max_age_s: int = 2 * 86400) -> dict:
    """Continuous vehicle points that have reported in the last two days."""
    out = {}
    for p in (doc.get("data") or {}).get("trafficRegistrationPoints", []):
        if p.get("trafficRegistrationType") != "VEHICLE" or p.get("registrationFrequency") != "CONTINUOUS":
            continue
        latest = _ts((((p.get("dataTimeSpan") or {}).get("latestData")) or {}).get("volumeByHour"))
        ll = (((p.get("location") or {}).get("coordinates")) or {}).get("latLon") or {}
        if latest and now - latest <= max_age_s and ll.get("lat") is not None:
            out[p["id"]] = (ll["lat"], ll["lon"])
    return out


def no_volume_query(ids: list[str], start: str, end: str) -> str:
    parts = []
    for i, pid in enumerate(ids):
        parts.append(
            f'p{i}: trafficData(trafficRegistrationPointId: "{pid}") {{ volume {{ byHour(from: "{start}", to: "{end}") '
            "{ edges { node { from to total { volumeNumbers { volume } coverage { percentage } } "
            "byLengthRange { lengthRange { lowerBound upperBound } total { volumeNumbers { volume } } } } } } } }")
    return "{ " + " ".join(parts) + " }"


def no_parse(doc: dict, ids: list[str], points: dict, source: str = "no-vegvesen") -> list[dict]:
    out = []
    data = doc.get("data") or {}
    for i, pid in enumerate(ids):
        edges = ((((data.get(f"p{i}") or {}).get("volume") or {}).get("byHour")) or {}).get("edges") or []
        best = None
        for e in edges:
            n = e.get("node") or {}
            tot = n.get("total") or {}
            vol = (tot.get("volumeNumbers") or {}).get("volume")
            cov = (tot.get("coverage") or {}).get("percentage") or 0
            if vol is not None and cov >= 50:
                best = n
        if not best:
            continue
        vol = best["total"]["volumeNumbers"]["volume"]
        heavy = None
        for lr in best.get("byLengthRange") or []:
            r = lr.get("lengthRange") or {}
            if r.get("lowerBound") == HEAVY_M and r.get("upperBound") is None:
                heavy = ((lr.get("total") or {}).get("volumeNumbers") or {}).get("volume")
        lat, lon = points[pid]
        out.append(site(source, pid, lat, lon, _ts(best["to"]), 3600, float(vol),
                        float(heavy) if heavy is not None else None, None))
    return out


def fetch_no(now: int | None = None, workers: int = 4) -> list[dict]:
    now = now or int(time.time())
    q = json.dumps({"query": NO_POINTS_Q}).encode()
    points = no_current_points(json.loads(get(NO_API, {"Content-Type": "application/json"}, q)), now)
    end = dt.datetime.fromtimestamp(now, dt.timezone.utc).replace(minute=0, second=0, microsecond=0)
    start = (end - dt.timedelta(hours=4)).isoformat()
    end_s = (end + dt.timedelta(hours=1)).isoformat()
    ids = sorted(points)
    batches = [ids[i:i + NO_BATCH] for i in range(0, len(ids), NO_BATCH)]

    def one(batch):
        body = json.dumps({"query": no_volume_query(batch, start, end_s)}).encode()
        return no_parse(json.loads(get(NO_API, {"Content-Type": "application/json"}, body)), batch, points)

    out = []
    with cf.ThreadPoolExecutor(workers) as ex:
        for rows in ex.map(one, batches):
            out.extend(rows)
    return out


# ---------------------------------------------------------------- Hong Kong, Transport Department

HK_DATA = "https://resource.data.one.gov.hk/td/traffic-detectors/rawSpeedVol-all.xml"
HK_LOCATIONS = "https://static.data.gov.hk/td/traffic-data-strategic-major-roads/info/traffic_speed_volume_occ_info.csv"
HK_TZ = dt.timezone(dt.timedelta(hours=8))


def hk_locations(text: str) -> dict:
    out = {}
    for r in csv.DictReader(io.StringIO(text.lstrip("﻿"))):
        lat, lon = _num(r.get("Latitude")), _num(r.get("Longitude"))
        if lat and lon:
            out[(r.get("AID_ID_Number") or "").strip()] = (lat, lon)
    return out


def hk_parse(xml: bytes, places: dict, source: str = "hk-td") -> list[dict]:
    root = ET.fromstring(xml)
    day = (root.findtext("date") or "").strip()
    periods = root.findall("./periods/period")
    if not periods or not day:
        return []
    per = periods[-1]
    end = per.findtext("period_to") or ""
    start = per.findtext("period_from") or ""
    try:
        t_end = dt.datetime.fromisoformat(f"{day}T{end}").replace(tzinfo=HK_TZ)
        t_start = dt.datetime.fromisoformat(f"{day}T{start}").replace(tzinfo=HK_TZ)
    except ValueError:
        return []
    if t_end < t_start:
        t_end += dt.timedelta(days=1)
    seconds = max(1, int((t_end - t_start).total_seconds()))
    out = []
    for det in per.findall("./detectors/detector"):
        did = (det.findtext("detector_id") or "").strip()
        if did not in places:
            continue
        flow, speeds, lanes = 0.0, [], 0
        for lane in det.findall("./lanes/lane"):
            if (lane.findtext("valid") or "").strip() != "Y":
                continue
            v = _num(lane.findtext("volume"))
            if v is None:
                continue
            per_h = v * 3600.0 / seconds
            flow += per_h
            lanes += 1
            speeds.append((_num(lane.findtext("speed")), per_h))
        if lanes:
            lat, lon = places[did]
            out.append(site(source, did, lat, lon, int(t_end.timestamp()), seconds, flow, None,
                            weighted_speed(speeds), lanes))
    return out


def fetch_hk() -> list[dict]:
    return hk_parse(get(HK_DATA), hk_locations(get(HK_LOCATIONS).decode("utf-8-sig", "replace")))


# ---------------------------------------------------------------- Minnesota, MnDOT IRIS

MN_SAMPLE = "https://data.dot.state.mn.us/iris/station_sample"
MN_CONFIG = "https://data.dot.state.mn.us/iris_xml/metro_config.xml.gz"


def mn_config(xml: bytes) -> dict:
    """station id -> (lat, lon, lanes)."""
    out = {}
    text = xml.decode("utf-8", "replace")
    text = re.sub(r"<!DOCTYPE.*?\]>", "", text, flags=re.S)  # skip the inline DTD
    for _, el in ET.iterparse(io.StringIO(text), events=("end",)):
        if el.tag == "r_node" and el.get("station_id"):
            lat, lon = _num(el.get("lat")), _num(el.get("lon"))
            if lat and lon:
                out[el.get("station_id")] = (lat, lon, _num(el.get("lanes"), int) or 1)
        if el.tag == "corridor":
            el.clear()
    return out


def mn_parse(doc: dict, stations: dict, source: str = "us-mn-iris") -> list[dict]:
    """IRIS station flow is the mean per lane (vehicles per hour), so the
    station total is flow x lanes; speed is in mph."""
    ts = _ts(doc.get("time_stamp"))
    period = int(doc.get("period") or 30)
    out = []
    for sid, vals in (doc.get("samples") or {}).items():
        if sid not in stations or not isinstance(vals, list) or not vals:
            continue
        flow = vals[0] if isinstance(vals[0], (int, float)) else None
        speed = vals[1] if len(vals) > 1 and isinstance(vals[1], (int, float)) else None
        if flow is None or flow < 0 or not ts:
            continue
        lat, lon, lanes = stations[sid]
        out.append(site(source, sid, lat, lon, ts + period, period, float(flow) * lanes, None,
                        speed * MPH_TO_KMH if speed and speed > 0 else None, lanes))
    return out


def fetch_mn() -> list[dict]:
    return mn_parse(json.loads(get(MN_SAMPLE)), mn_config(get(MN_CONFIG)))


# ---------------------------------------------------------------- sweep

FETCHERS = {
    "nl-ndw": fetch_ndw, "be-vl-miv": fetch_miv, "fr-dir": fetch_fr, "fi-digitraffic": fetch_fi,
    "no-vegvesen": fetch_no, "hk-td": fetch_hk, "us-mn-iris": fetch_mn,
}


def to_table(rows: list[dict], sweep_ts: int) -> pa.Table:
    cols = {f.name: [] for f in OBS}
    for r in rows:
        r = {**r, "sweep_ts": sweep_ts}
        for f in OBS:
            cols[f.name].append(r.get(f.name))
    arrays = [pa.array(cols[f.name], pa.int64()).cast(f.type) if pa.types.is_timestamp(f.type)
              else pa.array(cols[f.name], f.type) for f in OBS]
    return pa.Table.from_arrays(arrays, schema=OBS)


def sweep(names: list[str] | None = None, sweep_ts: int | None = None) -> tuple[pa.Table, dict]:
    sweep_ts = sweep_ts or int(time.time())
    names = names or list(FETCHERS)
    rows, per = [], {}

    def run(name):
        t0 = time.time()
        try:
            got = FETCHERS[name]()
            return name, got, None, time.time() - t0
        except Exception as e:  # noqa: BLE001 - one source must not sink the sweep
            return name, [], f"{type(e).__name__}: {e}"[:200], time.time() - t0

    with cf.ThreadPoolExecutor(len(names)) as ex:
        for name, got, err, secs in ex.map(run, names):
            max_age = SOURCES[name]["max_age_s"]
            fresh = [r for r in got if r["measured_ts"] and sweep_ts - max_age <= r["measured_ts"] <= sweep_ts + 600
                     and -90 <= r["lat"] <= 90 and -180 <= r["lon"] <= 180]
            rows.extend(fresh)
            st = {"sites": len(fresh), "stale_or_bad": len(got) - len(fresh), "seconds": round(secs, 1)}
            if fresh:
                st["flow_veh_h"] = round(sum(r["flow_veh_h"] for r in fresh))
                hv = [r for r in fresh if r["heavy_veh_h"] is not None]
                if hv:
                    st["heavy_share"] = round(sum(r["heavy_veh_h"] for r in hv) / max(1.0, sum(r["flow_veh_h"]
                                                                                            for r in hv)), 3)
                st["newest_measurement"] = dt.datetime.fromtimestamp(
                    max(r["measured_ts"] for r in fresh), dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            if err:
                st["error"] = err
            per[name] = st
    stats = {
        "sweep_ts": dt.datetime.fromtimestamp(sweep_ts, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "sources": per,
        "sites": len(rows),
        "attribution": {k: SOURCES[k]["attribution"] for k in names},
    }
    return to_table(rows, sweep_ts), stats
