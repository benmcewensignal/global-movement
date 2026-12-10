"""Release notes for a day's run: python -m movement.notes run.json"""

from __future__ import annotations

import json
import sys


def render(run: dict) -> str:
    s = run["summary"]
    gb = run.get("bytes", 0) / 1e9
    return "\n".join([
        f"**Air, {run['date']} (UTC).** Source: adsb.lol globe_history, ODbL 1.0.",
        "",
        f"- Aircraft tracked: {s['aircraft_tracked']:,} ({s['aircraft_flew']:,} airborne at some point)",
        f"- Airborne at the peak: {s['airborne_peak']:,} at {s['airborne_peak_utc']} UTC; "
        f"lowest {s['airborne_low']:,} at {s['airborne_low_utc']} UTC",
        f"- Large aircraft (ADS-B categories A3 to A5): {s['large_share_of_airborne']:.1%} of airborne minutes",
        f"- Sensor coverage: {s['coverage_share_of_earth']:.1%} of the Earth's surface "
        f"({s['coverage_cells_res3']:,} H3 resolution-3 cells)",
        f"- Interpolated minutes: {s['interpolated_share']:.1%}",
        f"- Flight paths for the globe: {run['trips']['large']['trips']:,} airliner and "
        f"{run['trips']['other']['trips']:,} other, {run['trips']['bridges']:,} joined across gaps in coverage"
        if run.get("trips") else "",
        f"- Implausible position jumps dropped: {run.get('jumps_dropped', 0):,}",
        "",
        "Assets: `tracks` (one row per aircraft per minute), `grid` (H3 resolution 4, five-minute sums), "
        "`coverage` (H3 resolution 3), `web` (map frames), `trips-large` and `trips-other` (globe flight paths), "
        "`run` (these statistics).",
        "",
        f"Streamed {gb:.2f} GB in {run.get('total_seconds', 0):.0f} s.",
        "",
    ])


def main() -> int:
    with open(sys.argv[1]) as f:
        sys.stdout.write(render(json.load(f)))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
