"""Probe keyless electricity and gas sources from a runner. Writes probe/energy.json.

    python -m movement.energy_probe probe
"""

from __future__ import annotations

import datetime as dt
import json
import os
import sys

import urllib.parse
import urllib.request

from movement.roads_probe import UA, fetch, sample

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


EIA_Q = urllib.parse.urlencode({
    "type[0]": "D", "respondent[0]": "US48", "start": f"{d1:%m%d%Y} 00:00:00", "end": f"{today:%m%d%Y} 23:00:00",
    "frequency": "hourly", "timezone": "Eastern", "limit": "200", "offset": "0"})
SP = f"{today}"

SOURCES_2 = [
    ("ca_ieso_genoutput", "https://reports-public.ieso.ca/public/GenOutputCapability/PUB_GenOutputCapability.xml", {}, None),
    ("ca_ieso_realtime_totals", "https://reports-public.ieso.ca/public/RealtimeTotals/PUB_RealtimeTotals.xml", {}, None),
    ("ca_ieso_intertie", "https://reports-public.ieso.ca/public/IntertieScheduleFlow/PUB_IntertieScheduleFlow.xml",
     {}, None),
    ("ca_aeso_csd", "http://ets.aeso.ca/ets_web/ip/Market/Reports/CSDReportServlet", {}, None),
    ("ca_hydroquebec", "https://donnees.hydroquebec.com/api/explore/v2.1/catalog/datasets/production-electricite-quebec/"
     "records?limit=3&order_by=date%20desc", {}, None),
    ("us_bpa_baltwg", "https://transmission.bpa.gov/business/operations/Wind/baltwg.txt", {}, None),
    ("us_miso_fuelmix", "https://api.misoenergy.org/MISORTWDDataBroker/DataBrokerServices.asmx?messageType=getfuelmix"
     "&returnType=json", {}, None),
    ("us_spp_genmix", "https://portal.spp.org/file-browser-api/download/generation-mix-historical?path=%2FGenMix2Hour.csv",
     {}, None),
    ("us_pjm_no_key", "https://api.pjm.com/api/v1/gen_by_fuel?rowCount=5", {}, None),
    ("us_isone_no_account", "https://webservices.iso-ne.com/api/v1.1/genfuelmix/current", {}, None),
    ("us_eia_gridmonitor_json", "https://www.eia.gov/electricity/930-api/region_data/series_data?" + EIA_Q, {}, None),
    ("jp_tepco_demand", "https://www.tepco.co.jp/forecast/html/images/juyo-d1-j.csv", {}, None),
    ("tw_taipower_units", "https://www.taipower.com.tw/d006/loadGraph/loadGraph/data/genary.json", {}, None),
    ("br_ons_energia_agora", "https://integra.ons.org.br/api/energiaagora/GetBalancoEnergetico/null", {}, None),
    ("in_vidyutpravah", "https://vidyutpravah.in/", {}, None),
    ("au_aemo_nem_summary", "https://visualisations.aemo.com.au/aemo/apps/api/report/ELEC_NEM_SUMMARY", {}, None),
    ("au_aemo_scada_index", "https://nemweb.com.au/Reports/Current/Dispatch_SCADA/", {}, None),
    ("gb_elexon_pn_units", f"https://data.elexon.co.uk/bmrs/api/v1/balancing/physical/all?dataset=PN&settlementDate={SP}"
     "&settlementPeriod=30", {}, None),
    ("gb_elexon_b1610_units", f"https://data.elexon.co.uk/bmrs/api/v1/datasets/B1610?settlementDate={today - dt.timedelta(days=6)}"
     "&settlementPeriod=30", {}, None),
    ("gb_elexon_bmunits", "https://data.elexon.co.uk/bmrs/api/v1/reference/bmunits/all", {}, None),
    ("eu_entsog_connectionpoints", "https://transparency.entsog.eu/api/v1/connectionpoints?limit=3", {}, None),
    ("eu_entsog_interconnections", "https://transparency.entsog.eu/api/v1/interconnections?limit=3", {}, None),
]

SAMPLES_2 = [
    ("ec_catalog.json", "https://api.energy-charts.info/v2", {}, None, 0),
    ("ec_public_power_de.json", "https://api.energy-charts.info/public_power?country=de", {}, None, 0),
    ("ec_cbpf_de.json", "https://api.energy-charts.info/cbpf?country=de", {}, None, 0),
    ("ec_cbet_de.json", "https://api.energy-charts.info/cbet?country=de", {}, None, 0),
    ("entsog_flows_hour.json", "https://transparency.entsog.eu/api/v1/operationaldatas?indicator=Physical%20Flow"
     f"&periodType=hour&from={d1}&to={today}&limit=60", {}, None, 0),
    ("elexon_fuelinst.json", f"https://data.elexon.co.uk/bmrs/api/v1/datasets/FUELINST?publishDateTimeFrom={today}"
     f"T00:00:00Z&publishDateTimeTo={today}T23:59:59Z", {}, None, 0),
    ("aemo_nem_summary.json", "https://visualisations.aemo.com.au/aemo/apps/api/report/ELEC_NEM_SUMMARY", {}, None, 0),
]


def tail(dest: str, name: str, url: str, keep: int) -> dict:
    info: dict = {"url": url}
    try:
        req = urllib.request.Request(url, headers={"User-Agent": UA})
        with urllib.request.urlopen(req, timeout=120) as r:
            raw = r.read(256 << 20)
        info.update(status=200, bytes=len(raw))
        with open(os.path.join(dest, name), "wb") as f:
            f.write(raw[-keep:])
    except Exception as e:  # noqa: BLE001
        info["error"] = f"{type(e).__name__}: {e}"[:300]
    return info


def main() -> int:
    dest = sys.argv[1] if len(sys.argv) > 1 else "probe"
    os.makedirs(dest, exist_ok=True)
    if len(sys.argv) > 2 and sys.argv[2] == "2":
        out = {name: fetch(url, h, b) for name, url, h, b in SOURCES_2}
        out["_samples"] = {name: sample(dest, name, url, h, b, keep) for name, url, h, b, keep in SAMPLES_2}
        out["_tail"] = tail(dest, "eia930_balance_tail.csv",
                            f"https://www.eia.gov/electricity/gridmonitor/sixMonthFiles/EIA930_BALANCE_{today.year}_Jul_Dec.csv",
                            6000)
        out["_time_utc"] = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        with open(os.path.join(dest, "energy2.json"), "w") as f:
            json.dump(out, f, indent=1, ensure_ascii=False)
        return 0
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
