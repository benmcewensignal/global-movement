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


def render_sea(run: dict) -> str:
    s = run["summary"]
    shares = ", ".join(f"{k} {v:.0%}" for k, v in run.get("feed_share", {}).items())
    missing = run.get("buckets_missing", [])
    return "\n".join([
        f"**Sea, {run['date']} (UTC).** Source: {run['attribution']}",
        "",
        f"- Sweeps: {run['sweeps']} of 48 half-hours"
        + (f" (missing {', '.join(missing[:12])}{'...' if len(missing) > 12 else ''})" if missing else ""),
        f"- Vessels heard per sweep (last 30 minutes): mean {run['vessels_per_sweep']['mean']:,.0f}, "
        f"range {run['vessels_per_sweep']['min']:,} to {run['vessels_per_sweep']['max']:,}",
        f"- Peak: {s['vessels_peak']:,} in the half-hour from {s['vessels_peak_utc']} UTC",
        f"- Average per half-hour: {s['cargo_mean']:,.0f} cargo, {s['tanker_mean']:,.0f} tankers, "
        f"{s['passenger_mean']:,.0f} passenger, {s['fishing_mean']:,.0f} fishing; {s['moving_mean']:,.0f} under way",
        f"- Feeds behind the latest reports: {shares}",
        f"- Left out because the latest report came through aisstream (no reuse terms): "
        f"about {run.get('left_out_aisstream_mean', 0):,.0f} vessels per sweep",
        f"- Receiver coverage: {s['coverage_share_of_earth']:.1%} of the Earth's surface "
        f"({s['coverage_cells_res3']:,} H3 resolution-3 cells)",
        f"- Public track rows: {run['public_rows']:,} from {run['public_vessels']:,} vessels "
        "(BarentsWatch, Digitraffic and volunteer stations only)",
        "",
        "Assets: `tracks-open` (one row per vessel per sweep, republishable feeds only, each row keeps its feed), "
        "`grid` (H3 resolution 4, half-hour sums from all usable feeds), `coverage` (H3 resolution 3), "
        "`web` (map frames), `run` (these statistics). The `sea-<date>T<HHMM>-*` files are the individual sweeps.",
        "",
        "AISHub positions are counted in the grid but never published, as its terms allow derived statistics "
        "and forbid passing on positions. Derived data: ODbL 1.0.",
        "",
    ])


def render_transit(run: dict) -> str:
    s = run["summary"]
    kinds = ", ".join(f"{k} {v:.0%}" for k, v in run.get("kind_share", {}).items())
    missing = run.get("buckets_missing", [])
    return "\n".join([
        f"**Transit, {run['date']} (UTC).** Source: public GTFS Realtime vehicle feeds that need no key, "
        "listed in the Transitland Atlas.",
        "",
        f"- Sweeps: {run['sweeps']} of 48 half-hours"
        + (f" (missing {', '.join(missing[:12])}{'...' if len(missing) > 12 else ''})" if missing else ""),
        f"- Feeds answering: {run['feeds_ok_mean']:.0f} of {run['feeds']} on average",
        f"- Vehicles reporting per sweep (last 10 minutes): mean {run['vehicles_per_sweep']['mean']:,.0f}, "
        f"range {run['vehicles_per_sweep']['min']:,} to {run['vehicles_per_sweep']['max']:,}",
        f"- Peak: {s['vehicles_peak']:,} in the half-hour from {s['vehicles_peak_utc']} UTC",
        f"- Average per half-hour: {s['bus_mean']:,.0f} buses, {s['tram_mean']:,.0f} trams, "
        f"{s['metro_mean']:,.0f} metro, {s['rail_mean']:,.0f} trains, {s['ferry_mean']:,.0f} ferries",
        f"- Vehicle kinds across sweeps: {kinds}",
        f"- Public track rows: {run['public_rows']:,} from {run['public_vehicles']:,} vehicles (open-licence feeds only)",
        "",
        "Assets: `tracks-open` (one row per vehicle per sweep, open-licence feeds only), `grid` (H3 resolution 4, "
        "half-hour sums from every usable feed), `coverage` (H3 resolution 3), `web` (map frames), `run`. "
        "The `transit-<date>T<HHMM>-*` files are the individual sweeps.",
        "",
        "Feeds with no recorded licence, or one that allows derived products but not redistribution, are counted "
        "in the grid and never published as positions. Derived data: ODbL 1.0, with each open feed's attribution "
        "in the run file.",
        "",
    ])


def render_road(run: dict) -> str:
    names = {"nl-ndw": "Netherlands", "be-vl-miv": "Flanders", "fr-dir": "France (state-run national roads)",
             "fi-digitraffic": "Finland", "no-vegvesen": "Norway", "hk-td": "Hong Kong",
             "us-mn-iris": "Minneapolis-St Paul"}
    lines = [f"**Road, {run['date']} (UTC).** Open road-sensor feeds, no keys.", "",
             f"- Sweeps: {run['sweeps']} of 48 half-hours", ""]
    lines.append("| Source | Sites (mean) | Flow, mean half hour (veh/h) | Peak (UTC) | Heavy share | Speed (km/h) |")
    lines.append("|---|---|---|---|---|---|")
    for k, v in run.get("summary", {}).items():
        hs = f"{v['heavy_share']:.1%}" if v.get("heavy_share") is not None else "not split"
        sp = f"{v['speed_kmh']:.0f}" if v.get("speed_kmh") is not None else "none"
        lines.append(f"| {names.get(k, k)} | {v['sites_mean']:,.0f} | {v['flow_veh_h_mean']:,} | "
                     f"{v.get('flow_peak_utc') or ''} | {hs} | {sp} |")
    down = run.get("sweeps_with_source_down") or {}
    if down:
        lines += ["", "Sweeps where a source was down or empty: " + ", ".join(f"{names.get(k, k)} {n}"
                                                                           for k, n in down.items())]
    lines += ["", "Flow is the sum of vehicles per hour passing a source's measuring sites, so it compares a "
              "source with itself over time, not countries with each other. Heavy means vehicles longer than "
              "5.6 m (Netherlands, Norway) or MIV classes 4 and 5 (Flanders).", "",
              "Assets: `sites-open` (Finland and Norway, one row per site per sweep), `grid` (H3 resolution 4, "
              "half hours, every source), `coverage`, `web` (map frames), `run`. Credits are in the run file.", ""]
    return "\n".join(lines)


def main() -> int:
    with open(sys.argv[1]) as f:
        run = json.load(f)
    r = {"sea": render_sea, "transit": render_transit, "road": render_road}.get(run.get("mode"), render)
    sys.stdout.write(r(run))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
