"""Probe keyless electricity and gas sources from a runner. Writes probe/energy.json.

    python -m movement.energy_probe probe
"""

from __future__ import annotations

import datetime as dt
import json
import os
import sys

from movement.roads_probe import fetch

today = dt.datetime.now(dt.timezone.utc).date()
d1 = today - dt.timedelta(days=1)
d3 = today - dt.timedelta(days=3)

SOURCES = [
    ("ec_catalog", "https://api.energy-charts.info/v2", {}, None),
    ("ec_public_power_de", "https://api.energy-charts.info/public_power?country=de", {}, None),
    ("ec_public_power_fr", "https://api.energy-charts.info/public_power?country=fr", {}, None),
    ("ec_cbpf_de", "https://api.energy-charts.info/cbpf?country=de", {}, None),
    ("ec_price_de", "https://api.energy-charts.info/price?bzn=DE-LU", {}, None),
    ("ec_frequency", "https://api.energy-charts.info/frequency", {}, None),
    ("gb_elexon_current", "https://data.elexon.co.uk/bmrs/api/v1/generation/outturn/current", {}, None),
    ("gb_elexon_fuelinst", f"https://data.elexon.co.uk/bmrs/api/v1/datasets/FUELINST?publishDateTimeFrom={today}T00:00:00Z"
     f"&publishDateTimeTo={today}T23:59:59Z", {}, None),
    ("gb_elexon_freq", "https://data.elexon.co.uk/bmrs/api/v1/system/frequency", {}, None),
    ("gb_carbon_intensity", "https://api.carbonintensity.org.uk/intensity", {}, None),
    ("eu_entsog_flows", "https://transparency.entsog.eu/api/v1/operationaldatas?indicator=Physical%20Flow&periodType=day"
     f"&from={d3}&to={d1}&limit=5", {}, None),
    ("us_eia930_balance", f"https://www.eia.gov/electricity/gridmonitor/sixMonthFiles/EIA930_BALANCE_{today.year}_Jul_Dec.csv",
     {}, None),
    ("us_eia930_interchange", f"https://www.eia.gov/electricity/gridmonitor/sixMonthFiles/EIA930_INTERCHANGE_{today.year}_Jul_Dec.csv",
     {}, None),
    ("us_caiso_fuel", "https://www.caiso.com/outlook/current/fuelsource.csv", {}, None),
    ("us_ercot_fuelmix", "https://www.ercot.com/api/1/services/read/dashboards/fuel-mix.json", {}, None),
    ("us_nyiso_fuelmix", f"https://mis.nyiso.com/public/csv/rtfuelmix/{today:%Y%m%d}rtfuelmix.csv", {}, None),
    ("au_aemo_dispatch_index", "https://nemweb.com.au/Reports/Current/DispatchIS_Reports/", {}, None),
    ("eu_entsoe_no_token", "https://web-api.tp.entsoe.eu/api?documentType=A65&processType=A16&outBiddingZone_Domain="
     "10Y1001A1001A83F", {}, None),
]


def main() -> int:
    dest = sys.argv[1] if len(sys.argv) > 1 else "probe"
    os.makedirs(dest, exist_ok=True)
    out = {name: fetch(url, h, b) for name, url, h, b in SOURCES}
    out["_time_utc"] = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    with open(os.path.join(dest, "energy.json"), "w") as f:
        json.dump(out, f, indent=1, ensure_ascii=False)
    for k, v in out.items():
        if isinstance(v, dict):
            print(k, v.get("status"), v.get("error", ""), v.get("bytes_read"), v.get("seconds"))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
