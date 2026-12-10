"""Probe keyless road-traffic sources from a GitHub runner (the build sandbox
can't reach them). Writes probe/roads.json: status, size, timing and a short
sample per source.

    python -m movement.roads_probe probe
"""

from __future__ import annotations

import gzip
import io
import json
import os
import sys
import time
import urllib.error
import urllib.request
import zipfile

UA = "global-movement/0.1 (+https://github.com/benmcewensignal/global-movement)"
CAP = 8 << 20
SAMPLE = 900

NORWAY_Q = ('{"query":"{ trafficRegistrationPoints(searchQuery: {roadCategoryIds: [E]}) '
            '{ id name location { coordinates { latLon { lat lon } } } } }"}')

SOURCES = [
    # name, url, extra headers, POST body
    ("nl_ndw_index", "https://opendata.ndw.nu/", {}, None),
    ("nl_ndw_trafficspeed", "https://opendata.ndw.nu/trafficspeed.xml.gz", {}, None),
    ("fi_digitraffic_tms", "https://tie.digitraffic.fi/api/tms/v1/stations/data",
     {"Digitraffic-User": "global-movement"}, None),
    ("fi_digitraffic_tms_stations", "https://tie.digitraffic.fi/api/tms/v1/stations",
     {"Digitraffic-User": "global-movement"}, None),
    ("be_flanders_miv", "http://miv.opendata.belfla.be/miv/verkeersdata", {}, None),
    ("be_flanders_miv_config", "http://miv.opendata.belfla.be/miv/configuratie/xml", {}, None),
    ("fr_dir_qtv_index", "https://tipi.bison-fute.gouv.fr/bison-fute-ouvert/publicationsDIR/QTV-DIR/", {}, None),
    ("fr_dir_index", "https://tipi.bison-fute.gouv.fr/bison-fute-ouvert/publicationsDIR/", {}, None),
    ("no_trafikkdata_points", "https://trafikkdata-api.atlas.vegvesen.no/",
     {"Content-Type": "application/json"}, NORWAY_Q),
    ("uk_webtris_sites", "https://webtris.nationalhighways.co.uk/api/v1.0/sites", {}, None),
    ("uk_webtris_daily", "https://webtris.nationalhighways.co.uk/api/v1.0/reports/Daily?sites=5688"
     "&start_date=08122026&end_date=09122026&page=1&page_size=50", {}, None),
    ("de_truck_toll_daily", "https://www.destatis.de/DE/Themen/Branchen-Unternehmen/Industrie-Verarbeitendes-Gewerbe/"
     "Publikationen/Downloads-Konjunktur/statistischer-bericht-lkw-maut-fahrleistungsindex-5421901.xlsx"
     "?__blob=publicationFile", {}, None),
    ("hk_td_raw", "https://resource.data.one.gov.hk/td/traffic-detectors/rawSpeedVol-all.xml", {}, None),
    ("hk_td_speedmap", "https://resource.data.one.gov.hk/td/speedmap.xml", {}, None),
    ("tw_freeway_vdlive", "https://tisvcloud.freeway.gov.tw/history/motc20/VDLive.xml", {}, None),
    ("tw_freeway_vd_static", "https://tisvcloud.freeway.gov.tw/history/motc20/VD.xml", {}, None),
    ("us_mn_iris_stat", "https://data.dot.state.mn.us/iris_xml/stat_sample.xml.gz", {}, None),
    ("us_mn_iris_station", "https://data.dot.state.mn.us/iris/station_sample", {}, None),
    ("us_nyc_speeds", "https://data.cityofnewyork.us/resource/i4gi-tjb9.json?$limit=3&$order=data_as_of%20DESC",
     {}, None),
    ("us_chicago_segments", "https://data.cityofchicago.org/resource/4g9f-3jbs.json?$limit=3&$order=time%20DESC",
     {}, None),
    ("jp_jartic_5m", "https://api.jartic-open-traffic.org/geoserver?service=WFS&version=2.0.0&request=GetFeature"
     "&typeNames=t_travospublic_measure_5m&srsName=EPSG:4326&outputFormat=application/json&count=3", {}, None),
    ("es_madrid_pm", "https://informo.madrid.es/informo/tmadrid/pm.xml", {}, None),
    ("fr_paris_counters", "https://opendata.paris.fr/api/explore/v2.1/catalog/datasets/comptages-routiers-permanents/"
     "records?limit=3&order_by=t_1h%20desc", {}, None),
]


NORWAY_VOL = ('{"query":"{ trafficData(trafficRegistrationPointId: \\"52742V2282262\\") { volume { byHour('
              'from: \\"2026-12-10T00:00:00+00:00\\", to: \\"2026-12-10T23:00:00+00:00\\") { edges { node { from to '
              'total { volumeNumbers { volume } coverage { percentage } } } } } } } }"}')

SOURCES_2 = [
    ("fr_dir_qtv_listing", "https://tipi.bison-fute.gouv.fr/bison-fute-ouvert/publicationsDIR/QTV-DIR/", {}, None),
    ("no_trafikkdata_volume_today", "https://trafikkdata-api.atlas.vegvesen.no/",
     {"Content-Type": "application/json"}, NORWAY_VOL),
]


def fetch(url: str, headers: dict, body: str | None) -> dict:
    t0 = time.time()
    req = urllib.request.Request(url, data=body.encode() if body else None,
                                 headers={"User-Agent": UA, "Accept-Encoding": "gzip", **headers},
                                 method="POST" if body else "GET")
    out: dict = {"url": url}
    try:
        with urllib.request.urlopen(req, timeout=45) as r:
            out["status"] = r.status
            out["content_type"] = r.headers.get("Content-Type")
            out["content_length"] = r.headers.get("Content-Length")
            out["last_modified"] = r.headers.get("Last-Modified")
            raw = r.read(CAP)
            out["bytes_read"] = len(raw)
            out["truncated"] = len(raw) == CAP
            data = raw
            if raw[:2] == b"\x1f\x8b":
                try:
                    data = gzip.GzipFile(fileobj=io.BytesIO(raw)).read(CAP * 4)
                except (OSError, EOFError):
                    data = gzip.decompress(raw[: len(raw)]) if not out["truncated"] else b""
                out["gunzipped_bytes"] = len(data)
            if raw[:2] == b"PK":
                try:
                    z = zipfile.ZipFile(io.BytesIO(raw))
                    out["zip_members"] = z.namelist()[:20]
                except zipfile.BadZipFile:
                    out["zip_members"] = "bad zip (truncated?)"
            else:
                out["sample"] = data[:SAMPLE].decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        out["status"] = e.code
        out["error_body"] = e.read(600).decode("utf-8", "replace")
    except Exception as e:  # noqa: BLE001
        out["error"] = f"{type(e).__name__}: {e}"[:300]
    out["seconds"] = round(time.time() - t0, 2)
    return out


def main() -> int:
    global SAMPLE
    dest = sys.argv[1] if len(sys.argv) > 1 else "probe"
    second = len(sys.argv) > 2 and sys.argv[2] == "2"
    os.makedirs(dest, exist_ok=True)
    if second:
        SAMPLE = 6000
        results = {name: fetch(url, h, b) for name, url, h, b in SOURCES_2}
        listing = results["fr_dir_qtv_listing"].get("sample", "")
        import re
        files = [f for f in re.findall(r'href="([^"?/][^"]*)"', listing) if not f.startswith("/")]
        results["fr_dir_qtv_files"] = files
        if files:
            base = "https://tipi.bison-fute.gouv.fr/bison-fute-ouvert/publicationsDIR/QTV-DIR/"
            SAMPLE = 1500
            results["fr_dir_qtv_first_file"] = fetch(base + files[0], {}, None)
    else:
        results = {name: fetch(url, h, b) for name, url, h, b in SOURCES}
    results["_time_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    with open(os.path.join(dest, "roads2.json" if second else "roads.json"), "w") as f:
        json.dump(results, f, indent=1, ensure_ascii=False)
    for k, v in results.items():
        if isinstance(v, dict):
            print(k, v.get("status"), v.get("error", ""), v.get("bytes_read"), v.get("seconds"))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
