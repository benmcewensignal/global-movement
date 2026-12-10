"""Build the list of live transit vehicle feeds from the Transitland Atlas.

The Atlas (https://github.com/transitland/transitland-atlas) is an open
registry of GTFS and GTFS Realtime feeds, with licence terms where known and
the operators that link each realtime feed to its timetable. This keeps every
GTFS Realtime feed that publishes vehicle positions without an API key, sorts
it by what its licence lets us do, and records the timetables whose routes.txt
says which vehicles are trains, trams, metros or buses.

Licence classes:
  open        a known open licence (or redistribution explicitly allowed):
              positions may be republished, with the feed's attribution.
  counts      derived products allowed but redistribution not stated, or no
              licence recorded: counted in the grid, positions not published.
  restricted  derived products or redistribution explicitly not allowed:
              not used.

    python -m movement.transit_feeds <atlas-dir> movement/data/transit_feeds.json
"""

from __future__ import annotations

import glob
import json
import os
import sys
from urllib.parse import urlparse

OPEN_SPDX = {
    "CC0-1.0", "CC-BY-3.0", "CC-BY-4.0", "CC-BY-SA-4.0", "ODbL-1.0", "ODC-By-1.0", "PDDL-1.0",
    "etalab-2.0", "NLOD-1.0", "NLOD-2.0", "OGL-UK-3.0", "OGL-Canada-2.0", "DL-DE-BY-2.0", "DL-DE-ZERO-2.0",
}

# Feeds that are not in the Atlas, or need a fixed identifying header rather than a key.
EXTRA_FEEDS = [
    {
        "id": "x-digitraffic~rail~fi~rt",
        "url": "https://rata.digitraffic.fi/api/v1/trains/gtfs-rt-locations",
        "licence": "open", "spdx": "CC-BY-4.0",
        "attribution": "Source: Fintraffic / digitraffic.fi, license CC 4.0 BY",
        "headers": {"Digitraffic-User": "global-movement"},
        "static": [], "default_route_type": 2, "operators": ["Finnish railways (all trains, incl. freight)"],
    },
]
HEADERS = {"api.entur.io": {"ET-Client-Name": "benmcewensignal-globalmovement"}}
# Feeds that carry one kind of vehicle but whose vehicles can't be matched to a timetable.
DEFAULT_ROUTE_TYPE = {"f-cercanías~renfe~rt": 2}


def licence_class(lic: dict) -> str:
    if lic.get("create_derived_product") == "no" or lic.get("redistribution_allowed") == "no":
        return "restricted"
    if lic.get("spdx_identifier") in OPEN_SPDX or lic.get("redistribution_allowed") == "yes":
        return "open"
    return "counts"


def build(atlas_dir: str) -> list[dict]:
    feeds: dict[str, dict] = {}
    operators: list[tuple[dict, str | None]] = []
    for fn in sorted(glob.glob(os.path.join(atlas_dir, "feeds", "*.dmfr.json"))):
        with open(fn) as f:
            d = json.load(f)
        for feed in d.get("feeds", []):
            feeds[feed["id"]] = feed
            for op in feed.get("operators", []):
                operators.append((op, feed["id"]))
        for op in d.get("operators", []):
            operators.append((op, None))

    statics: dict[str, set[str]] = {}
    names: dict[str, set[str]] = {}
    for op, parent in operators:
        ids = {a["feed_onestop_id"] for a in op.get("associated_feeds", []) if a.get("feed_onestop_id")}
        if parent:
            ids.add(parent)
        st = {i for i in ids if feeds.get(i, {}).get("spec") == "gtfs"}
        for i in ids:
            if feeds.get(i, {}).get("spec") == "gtfs-rt":
                statics.setdefault(i, set()).update(st)
                names.setdefault(i, set()).add(op.get("name") or op.get("onestop_id"))

    out = []
    for fid, feed in sorted(feeds.items()):
        url = (feed.get("urls") or {}).get("realtime_vehicle_positions")
        if feed.get("spec") != "gtfs-rt" or not url or feed.get("authorization"):
            continue
        lic = feed.get("license") or {}
        cls = licence_class(lic)
        if cls == "restricted":
            continue
        ops = sorted(names.get(fid, []))
        attribution = lic.get("attribution_text") or (
            f"Data: {', '.join(ops[:3])}{' and others' if len(ops) > 3 else ''}" if ops else f"Data: {urlparse(url).netloc}")
        static_urls = sorted({(feeds[s].get("urls") or {}).get("static_current") for s in statics.get(fid, [])} - {None})
        out.append({
            "id": fid, "url": url, "licence": cls, "spdx": lic.get("spdx_identifier"),
            "licence_url": lic.get("url"), "attribution": attribution,
            "headers": HEADERS.get(urlparse(url).netloc, {}),
            "static": static_urls, "operators": ops[:12],
            **({"default_route_type": DEFAULT_ROUTE_TYPE[fid]} if fid in DEFAULT_ROUTE_TYPE else {}),
        })
    return out + EXTRA_FEEDS


def main() -> int:
    atlas, dest = sys.argv[1], sys.argv[2]
    feeds = build(atlas)
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    with open(dest, "w") as f:
        json.dump({"source": "https://github.com/transitland/transitland-atlas", "feeds": feeds}, f, indent=0,
                  ensure_ascii=False)
    by = {}
    for x in feeds:
        by[x["licence"]] = by.get(x["licence"], 0) + 1
    print(json.dumps({"feeds": len(feeds), "by_licence": by,
                      "with_timetable": sum(1 for x in feeds if x["static"])}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
