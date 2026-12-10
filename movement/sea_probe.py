"""One-off probe of free AIS sources, run from GitHub Actions (the build
sandbox cannot reach them). Writes a summary and small samples to a folder.

    python -m movement.sea_probe --out probe --seconds 90
"""

from __future__ import annotations

import argparse
import collections
import gzip
import json
import socket
import time
import urllib.request

UA = "global-movement/0.1 (+https://github.com/benmcewensignal/global-movement)"


def _get_json(url: str, headers: dict | None = None, timeout: int = 60):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept-Encoding": "gzip", **(headers or {})})
    t0 = time.time()
    with urllib.request.urlopen(req, timeout=timeout) as r:
        raw = r.read()
        if r.headers.get("Content-Encoding") == "gzip":
            raw = gzip.decompress(raw)
    return json.loads(raw), len(raw), round(time.time() - t0, 2)


def _bbox(points):
    if not points:
        return None
    lats = [p[1] for p in points]
    lons = [p[0] for p in points]
    return [round(min(lons), 2), round(min(lats), 2), round(max(lons), 2), round(max(lats), 2)]


def probe_digitraffic(out: dict, samples: dict):
    h = {"Digitraffic-User": UA}
    data, nbytes, secs = _get_json("https://meri.digitraffic.fi/api/ais/v1/locations", h)
    feats = data.get("features", [])
    now_ms = time.time() * 1000
    ages = [now_ms - f["properties"].get("timestampExternal", 0) for f in feats if f.get("properties")]
    pts = [f["geometry"]["coordinates"] for f in feats if f.get("geometry")]
    out["digitraffic"] = {
        "locations": len(feats), "bytes": nbytes, "seconds": secs,
        "updated_10min": sum(a < 600_000 for a in ages), "updated_1h": sum(a < 3_600_000 for a in ages),
        "bbox": _bbox(pts), "top_keys": list(data.keys()),
    }
    samples["digitraffic_locations"] = feats[:3]
    vessels, nbytes, secs = _get_json("https://meri.digitraffic.fi/api/ais/v1/vessels", h)
    out["digitraffic"]["vessels"] = len(vessels)
    samples["digitraffic_vessels"] = vessels[:3]


def probe_kystverket(out: dict, samples: dict, seconds: int):
    from pyais import decode

    lines, raw_samples = 0, []
    types = collections.Counter()
    mmsis, pts = set(), []
    errors = 0
    buf = b""
    t_end = time.time() + seconds
    with socket.create_connection(("153.44.253.27", 5631), timeout=30) as s:
        s.settimeout(10)
        while time.time() < t_end:
            try:
                chunk = s.recv(65536)
            except socket.timeout:
                continue
            if not chunk:
                break
            buf += chunk
            *complete, buf = buf.split(b"\n")
            for line in complete:
                line = line.strip()
                if not line:
                    continue
                lines += 1
                if len(raw_samples) < 25:
                    raw_samples.append(line.decode(errors="replace"))
                body = line[line.find(b"!"):] if b"!" in line else line
                if b",1,1," not in body[:20]:
                    continue  # skip multi-sentence messages in the probe
                try:
                    m = decode(body).asdict()
                except Exception:
                    errors += 1
                    continue
                types[m.get("msg_type")] += 1
                mmsis.add(m.get("mmsi"))
                if m.get("lat") is not None and m.get("lon") is not None and abs(m["lat"]) <= 90:
                    pts.append([m["lon"], m["lat"]])
    out["kystverket"] = {
        "seconds": seconds, "lines": lines, "per_second": round(lines / seconds, 1),
        "single_sentence_types": dict(types.most_common(12)), "mmsi": len(mmsis),
        "decode_errors": errors, "bbox": _bbox(pts),
    }
    samples["kystverket_raw"] = raw_samples


def probe_openwaters(out: dict, samples: dict):
    res = {}
    for name, url in [("stats", "https://ais.openwaters.io/v1/stats"),
                      ("stations", "https://ais.openwaters.io/v1/stations")]:
        try:
            data, nbytes, secs = _get_json(url)
            res[name] = data if name == "stats" else (len(data) if isinstance(data, list) else
                                                      len(data.get("features", data.get("stations", []))))
        except Exception as e:  # keep probing the rest
            res[name] = f"error: {e}"
    for label, q in [("all", ""), ("max_age_600", "?max_age=600")]:
        try:
            data, nbytes, secs = _get_json("https://ais.openwaters.io/v1/vessels" + q, timeout=120)
            feats = data.get("features", []) if isinstance(data, dict) else data
            srcs = collections.Counter()
            keys = collections.Counter()
            for f in feats:
                p = f.get("properties", f)
                keys.update(p.keys())
                srcs[str(p.get("source") or p.get("src") or "?")] += 1
            pts = [f["geometry"]["coordinates"] for f in feats if isinstance(f, dict) and f.get("geometry")]
            res[label] = {"features": len(feats), "bytes": nbytes, "seconds": secs,
                          "sources": dict(srcs.most_common(15)), "property_keys": dict(keys.most_common(40)),
                          "bbox": _bbox(pts), "top_keys": list(data.keys()) if isinstance(data, dict) else "list"}
            samples[f"openwaters_vessels_{label}"] = feats[:3]
        except Exception as e:
            res[label] = f"error: {e}"
    out["openwaters"] = res


def probe_openwaters_api(out: dict, samples: dict, outdir: str):
    import os
    import urllib.error
    res = {}

    def fetch(label, url, keep=False):
        req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept-Encoding": "gzip"})
        try:
            with urllib.request.urlopen(req, timeout=120) as r:
                raw = r.read()
                if r.headers.get("Content-Encoding") == "gzip":
                    raw = gzip.decompress(raw)
                res[label] = {"status": r.status, "bytes": len(raw), "head": raw[:600].decode(errors="replace")}
                if keep:
                    with open(os.path.join(outdir, f"{label}.json"), "wb") as f:
                        f.write(raw)
        except urllib.error.HTTPError as e:
            res[label] = {"status": e.code, "body": e.read()[:1500].decode(errors="replace")}
        except Exception as e:
            res[label] = {"error": f"{type(e).__name__}: {e}"}

    fetch("openapi", "https://ais.openwaters.io/openapi.json", keep=True)
    fetch("vessels_plain", "https://ais.openwaters.io/v1/vessels")
    fetch("vessels_bbox_small", "https://ais.openwaters.io/v1/vessels?bbox=55,5,60,10", keep=True)
    fetch("vessels_bbox_400", "https://ais.openwaters.io/v1/vessels?bbox=40,-10,60,10")
    fetch("vessels_bbox_world", "https://ais.openwaters.io/v1/vessels?bbox=-90,-180,90,180")
    fetch("vessels_limit", "https://ais.openwaters.io/v1/vessels?limit=5")
    fetch("coverage_tiles", "https://ais.openwaters.io/v1/coverage/tiles.json")
    out["openwaters_api"] = res


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="probe")
    ap.add_argument("--seconds", type=int, default=90)
    a = ap.parse_args()
    import os
    os.makedirs(a.out, exist_ok=True)
    out, samples = {"time_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}, {}
    probes = [("openwaters_api", lambda: probe_openwaters_api(out, samples, a.out))]
    if a.seconds > 0:
        probes += [("digitraffic", lambda: probe_digitraffic(out, samples)),
                   ("kystverket", lambda: probe_kystverket(out, samples, a.seconds)),
                   ("openwaters", lambda: probe_openwaters(out, samples))]
    for name, fn in probes:
        try:
            fn()
        except Exception as e:
            out[name] = f"error: {type(e).__name__}: {e}"
    with open(os.path.join(a.out, "summary.json"), "w") as f:
        json.dump(out, f, indent=1, default=str)
    with open(os.path.join(a.out, "samples.json"), "w") as f:
        json.dump(samples, f, indent=1, default=str)
    print(json.dumps(out, indent=1, default=str))


if __name__ == "__main__":
    main()
