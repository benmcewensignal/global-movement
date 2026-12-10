"""Road layer tests. Fixtures are tiny hand-made documents shaped like each feed."""

import datetime as dt
import io
import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from movement import cli, roads
from movement.adapters import road_sensors as rs

D3 = ('xmlns:mc="http://datex2.eu/schema/3/messageContainer" xmlns:roa="http://datex2.eu/schema/3/roadTrafficData" '
      'xmlns:com="http://datex2.eu/schema/3/common" xmlns:loc="http://datex2.eu/schema/3/locationReferencing" '
      'xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"')


def ndw_msc(index, kind, lane, any_vehicle=False, lo=None, hi=None):
    veh = "<com:vehicleType>anyVehicle</com:vehicleType>" if any_vehicle else "".join(
        f"<com:lengthCharacteristic><com:comparisonOperator>{op}</com:comparisonOperator>"
        f"<com:vehicleLength>{v}</com:vehicleLength></com:lengthCharacteristic>"
        for op, v in (("greaterThan", lo), ("lessThanOrEqualTo", hi)) if v is not None)
    return (f'<roa:measurementSpecificCharacteristics index="{index}"><roa:measurementSpecificCharacteristics>'
            f"<roa:period>60.0</roa:period><roa:specificMeasurementValueType>{kind}</roa:specificMeasurementValueType>"
            f"<roa:specificVehicleCharacteristics>{veh}</roa:specificVehicleCharacteristics>"
            f"<roa:specificLane><loc:laneNumber>{lane}</loc:laneNumber></roa:specificLane>"
            "</roa:measurementSpecificCharacteristics></roa:measurementSpecificCharacteristics>")


NDW_CONFIG = f"""<mc:messageContainer {D3}><mc:payload><roa:measurementSiteTable>
<roa:measurementSite id="S1"><roa:measurementSiteNumberOfLanes>2</roa:measurementSiteNumberOfLanes>
{ndw_msc(1, "trafficFlow", 1, lo=2.4, hi=5.6)}{ndw_msc(2, "trafficFlow", 1, lo=5.6, hi=11.5)}
{ndw_msc(3, "trafficFlow", 1, any_vehicle=True)}{ndw_msc(4, "trafficSpeed", 1, any_vehicle=True)}
{ndw_msc(5, "trafficFlow", 2, any_vehicle=True)}{ndw_msc(6, "trafficSpeed", 2, any_vehicle=True)}
<roa:measurementSiteLocation><loc:pointByCoordinates><loc:pointCoordinates><loc:latitude>52.1</loc:latitude>
<loc:longitude>4.5</loc:longitude></loc:pointCoordinates></loc:pointByCoordinates></roa:measurementSiteLocation>
</roa:measurementSite>
<roa:measurementSite id="NOPLACE">{ndw_msc(1, "trafficFlow", 1, any_vehicle=True)}</roa:measurementSite>
</roa:measurementSiteTable></mc:payload></mc:messageContainer>"""


def ndw_pq(index, flow=None, speed=None):
    body = (f'<roa:basicData xsi:type="roa:TrafficFlow"><roa:vehicleFlow><com:vehicleFlowRate>{flow}'
            "</com:vehicleFlowRate></roa:vehicleFlow></roa:basicData>" if flow is not None else
            f'<roa:basicData xsi:type="roa:TrafficSpeed"><roa:averageVehicleSpeed><com:speed>{speed}</com:speed>'
            "</roa:averageVehicleSpeed></roa:basicData>")
    return (f'<roa:physicalQuantity index="{index}"><roa:physicalQuantity xsi:type="roa:SinglePhysicalQuantity">'
            f"{body}</roa:physicalQuantity></roa:physicalQuantity>")


NDW_DATA = f"""<mc:messageContainer {D3}><mc:payload><com:publicationTime>2026-12-10T16:18:00.001303569Z</com:publicationTime>
<roa:siteMeasurements><roa:measurementSiteReference id="S1"/>
{ndw_pq(1, flow=600)}{ndw_pq(2, flow=120)}{ndw_pq(3, flow=720)}{ndw_pq(4, speed=90.0)}
{ndw_pq(5, flow=1080)}{ndw_pq(6, speed=-1.0)}
</roa:siteMeasurements>
<roa:siteMeasurements><roa:measurementSiteReference id="UNKNOWN"/>{ndw_pq(1, flow=60)}</roa:siteMeasurements>
</mc:payload></mc:messageContainer>"""


def test_ndw():
    sites = rs.ndw_sites(NDW_CONFIG.encode())
    assert set(sites) == {"S1"} and sites["S1"]["lanes"] == 2
    assert sites["S1"]["idx"]["2"] == ("flow", (5.6, 11.5), 1)
    (row,) = rs.ndw_parse(NDW_DATA.encode(), sites)
    assert row["flow_veh_h"] == 1800            # any-vehicle flows of both lanes, not the classes
    assert row["heavy_veh_h"] == 120            # the class longer than 5.6 m
    assert row["speed_kmh"] == 90.0             # lane 2 has no valid speed
    assert row["measured_ts"] == int(dt.datetime(2026, 12, 10, 16, 18, tzinfo=dt.timezone.utc).timestamp())


MIV_CONFIG = """<mivconfig>
<meetpunt unieke_id="10"><beschrijvende_id>H1L10</beschrijvende_id><Ident_8>A001</Ident_8>
<lengtegraad_EPSG_4326>4,48</lengtegraad_EPSG_4326><breedtegraad_EPSG_4326>50,98</breedtegraad_EPSG_4326></meetpunt>
<meetpunt unieke_id="11"><beschrijvende_id>H1L20</beschrijvende_id><Ident_8>A001</Ident_8>
<lengtegraad_EPSG_4326>4,48</lengtegraad_EPSG_4326><breedtegraad_EPSG_4326>50,98</breedtegraad_EPSG_4326></meetpunt>
</mivconfig>"""


def miv_lane(uid, counts, speeds, defect="0"):
    md = "".join(f'<meetdata klasse_id="{k}"><verkeersintensiteit>{c}</verkeersintensiteit>'
                 f"<voertuigsnelheid_rekenkundig>{s}</voertuigsnelheid_rekenkundig></meetdata>"
                 for k, (c, s) in enumerate(zip(counts, speeds), start=1))
    return (f'<meetpunt unieke_id="{uid}"><tijd_waarneming>2026-12-10T17:17:00+01:00</tijd_waarneming>'
            f"<beschikbaar>1</beschikbaar><defect>{defect}</defect>{md}</meetpunt>")


def test_miv():
    cfg = rs.miv_config(MIV_CONFIG.encode())
    data = ("<miv>" + miv_lane("10", [0, 10, 2, 1, 2], [252, 100, 90, 80, 80])
            + miv_lane("11", [0, 5, 0, 0, 0], [252, 120, 252, 252, 252])
            + miv_lane("12", [9, 9, 9, 9, 9], [1, 1, 1, 1, 1]) + "</miv>")      # 12 is not configured
    (row,) = rs.miv_parse(data.encode(), cfg)
    assert row["site_id"] == "A001" and row["lanes"] == 2
    assert row["flow_veh_h"] == 20 * 60 and row["heavy_veh_h"] == 3 * 60
    assert row["speed_kmh"] == pytest.approx((100 * 10 + 90 * 2 + 80 * 3 + 120 * 5) / 20)
    assert row["lat"] == 50.98 and row["lon"] == 4.48


def test_lambert93_and_france():
    lat, lon = rs.lambert93_to_wgs84(700000, 6600000)
    assert lat == pytest.approx(46.5) and lon == pytest.approx(3.0)
    ref = ("code_pme;source;source_2;code_insee_commune;axe;pr_debut;abscisse_debut;pr_fin;abscisse_fin;"
           "sens_gestionnaire;sens_cardinal;sens_migratoire;sens_giratoire;longueur;nb_voies;x_deb;y_deb;x_fin;"
           "y_fin;code_traficolor\n"
           "MB631.B8;DIRSO;733131555;A620;31PR1G;751;31PR2G;604;1;SUD_NORD;W;INTERIEUR;834;0;572626.2;6284049.5;"
           "572552.9;6283075.0;TO31\n"
           "MUM76.h1;DIRNO;;;;0;;;;;;;3035;0;;;;;\n")
    places = rs.fr_ref(ref)
    assert set(places) == {"MB631.B8"}
    assert places["MB631.B8"][0] == pytest.approx(43.644, abs=0.01)      # Toulouse ring road
    xml = """<d2LogicalModel xmlns="http://datex2.eu/schema/2/2_0" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance">
    <payloadPublication><siteMeasurements><measurementSiteReference id="MB631.B8"/>
    <measurementTimeDefault>2026-12-10T17:12:00.000+01:00</measurementTimeDefault>
    <measuredValue index="0"><measuredValue><basicData xsi:type="TrafficFlow"><vehicleFlow>
    <vehicleFlowRate>5630</vehicleFlowRate></vehicleFlow></basicData></measuredValue></measuredValue>
    <measuredValue index="0"><measuredValue><basicData xsi:type="TrafficSpeed"><averageVehicleSpeed>
    <speed>57.7</speed></averageVehicleSpeed></basicData></measuredValue></measuredValue></siteMeasurements>
    <siteMeasurements><measurementSiteReference id="MUM76.h1"/>
    <measurementTimeDefault>2026-12-10T17:12:00.000+01:00</measurementTimeDefault></siteMeasurements>
    </payloadPublication></d2LogicalModel>"""
    (row,) = rs.datex2_v2_parse(xml.encode(), places, "fr-dir", 360)
    assert row["flow_veh_h"] == 5630 and row["speed_kmh"] == pytest.approx(57.7)
    assert row["measured_ts"] == int(dt.datetime(2026, 12, 10, 16, 12, tzinfo=dt.timezone.utc).timestamp())


def test_finland():
    stations = {"features": [{"id": 1, "geometry": {"coordinates": [24.6, 60.2, 30.0]}}]}
    sv = lambda name, v, end="2026-12-10T16:15:00Z": {"name": name, "value": v, "timeWindowEnd": end}  # noqa: E731
    data = {"stations": [
        {"id": 1, "sensorValues": [sv("OHITUKSET_5MIN_KIINTEA_SUUNTA1", 1404.0), sv("OHITUKSET_5MIN_KIINTEA_SUUNTA2", 600.0),
                                   sv("KESKINOPEUS_5MIN_KIINTEA_SUUNTA1", 80.0), sv("KESKINOPEUS_5MIN_KIINTEA_SUUNTA2", 100.0),
                                   sv("OHITUKSET_60MIN_KIINTEA_SUUNTA1", 1775.0)]},
        {"id": 2, "sensorValues": [sv("OHITUKSET_5MIN_KIINTEA_SUUNTA1", 10.0)]},                     # no position
        {"id": 3, "sensorValues": [{"name": "OHITUKSET_5MIN_LIUKUVA_SUUNTA1", "value": 300.0,
                                    "measuredTime": "2026-12-10T16:17:36Z"}]},                      # sliding only
    ]}
    stations["features"].append({"id": 3, "geometry": {"coordinates": [25.0, 61.0, 0.0]}})
    rows = {r["site_id"]: r for r in rs.fi_parse(data, stations)}
    assert rows["3"]["flow_veh_h"] == 300 and rows["3"]["speed_kmh"] is None
    row = rows["1"]
    assert row["flow_veh_h"] == 2004 and row["lat"] == 60.2
    assert row["speed_kmh"] == pytest.approx((80 * 1404 + 100 * 600) / 2004)


def test_norway():
    now = int(dt.datetime(2026, 12, 10, 16, 20, tzinfo=dt.timezone.utc).timestamp())
    pts = {"data": {"trafficRegistrationPoints": [
        {"id": "A", "trafficRegistrationType": "VEHICLE", "registrationFrequency": "CONTINUOUS",
         "location": {"coordinates": {"latLon": {"lat": 60.4, "lon": 11.2}}},
         "dataTimeSpan": {"latestData": {"volumeByHour": "2026-12-10T15:00:00+01:00"}}},
        {"id": "OLD", "trafficRegistrationType": "VEHICLE", "registrationFrequency": "CONTINUOUS",
         "location": {"coordinates": {"latLon": {"lat": 60.7, "lon": 11.1}}},
         "dataTimeSpan": {"latestData": {"volumeByHour": "2017-11-14T12:00:00+01:00"}}},
        {"id": "BIKE", "trafficRegistrationType": "BICYCLE", "registrationFrequency": "CONTINUOUS",
         "location": {"coordinates": {"latLon": {"lat": 59.9, "lon": 10.7}}},
         "dataTimeSpan": {"latestData": {"volumeByHour": "2026-12-10T15:00:00+01:00"}}},
    ]}}
    points = rs.no_current_points(pts, now)
    assert set(points) == {"A"}
    q = rs.no_volume_query(["A"], "2026-12-10T12:00:00+00:00", "2026-12-10T17:00:00+00:00")
    assert 'p0: trafficData(trafficRegistrationPointId: "A")' in q

    def node(start, vol, heavy, cov=100.0):
        return {"node": {"from": start, "to": start.replace(":00:00+01", ":59:59+01"),
                         "total": {"volumeNumbers": {"volume": vol}, "coverage": {"percentage": cov}},
                         "byLengthRange": [{"lengthRange": {"lowerBound": None, "upperBound": 5.6},
                                            "total": {"volumeNumbers": {"volume": vol - heavy}}},
                                           {"lengthRange": {"lowerBound": 5.6, "upperBound": None},
                                            "total": {"volumeNumbers": {"volume": heavy}}}]}}
    doc = {"data": {"p0": {"volume": {"byHour": {"edges": [
        node("2026-12-10T13:00:00+01:00", 701, 171), node("2026-12-10T14:00:00+01:00", 759, 179),
        node("2026-12-10T15:00:00+01:00", 300, 20, cov=30.0)]}}}}}               # last hour only part-covered
    (row,) = rs.no_parse(doc, ["A"], points)
    assert row["flow_veh_h"] == 759 and row["heavy_veh_h"] == 179 and row["period_s"] == 3600


def test_hong_kong():
    places = rs.hk_locations("AID_ID_Number,District,Latitude,Longitude\nAID01101,Southern,22.248091,114.152525\n")
    xml = """<raw_speed_volume_list><date>2026-12-11</date><periods><period><period_from>00:13:00</period_from>
    <period_to>00:13:30</period_to><detectors><detector><detector_id>AID01101</detector_id><lanes>
    <lane><lane_id>Fast Lane</lane_id><speed>79</speed><volume>1</volume><valid>Y</valid></lane>
    <lane><lane_id>Slow Lane</lane_id><speed>37</speed><volume>3</volume><valid>Y</valid></lane>
    <lane><lane_id>Middle Lane</lane_id><speed>0</speed><volume>9</volume><valid>N</valid></lane>
    </lanes></detector></detectors></period></periods></raw_speed_volume_list>"""
    (row,) = rs.hk_parse(xml.encode(), places)
    assert row["flow_veh_h"] == 4 * 120 and row["lanes"] == 2
    assert row["speed_kmh"] == pytest.approx((79 * 1 + 37 * 3) / 4)
    assert row["measured_ts"] == int(dt.datetime(2026, 12, 10, 16, 13, 30, tzinfo=dt.timezone.utc).timestamp())


def test_minnesota():
    cfg = rs.mn_config(b"""<?xml version='1.0' encoding='UTF-8'?>
<!DOCTYPE tms_config [
<!ELEMENT tms_config (corridor)*>
]>
<tms_config time_stamp='x'><corridor route='I-35' dir='NB'>
<r_node name='rnd_1' station_id='S1' lon='-93.25' lat='44.15' lanes='3'/>
<r_node name='rnd_2' lon='-93.2' lat='44.2' lanes='2'/></corridor></tms_config>""")
    assert cfg == {"S1": (44.15, -93.25, 3)}
    doc = {"time_stamp": "2026-12-10T10:18:00.000-06:00", "period": 30, "samples": {"S1": [690, 55], "S9": [1, 1]}}
    (row,) = rs.mn_parse(doc, cfg)
    assert row["flow_veh_h"] == 690 * 3 and row["speed_kmh"] == pytest.approx(55 * 1.609344)


def obs(rows, sweep_ts=1796919600):
    return rs.to_table([rs.site(**r) for r in rows], sweep_ts)


def test_road_grid_and_day():
    t0 = 1796919600  # 2026-12-10 16:20 UTC
    a = obs([dict(source="fi-digitraffic", site_id="1", lat=60.2, lon=24.6, measured_ts=t0 - 60, period_s=300,
                  flow=1000.0, speed=80.0),
             dict(source="fi-digitraffic", site_id="2", lat=60.2, lon=24.6001, measured_ts=t0 - 60, period_s=300,
                  flow=500.0, speed=None),
             dict(source="be-vl-miv", site_id="A", lat=50.98, lon=4.48, measured_ts=t0 - 60, period_s=60,
                  flow=1200.0, heavy=120.0, speed=100.0)], t0)
    g = roads.sweep_grid(a)
    assert g.schema == roads.SWEEP_GRID
    fi = [r for r in g.to_pylist() if r["source"] == "fi-digitraffic"][0]
    assert (fi["sites"], fi["flow_veh_h"], fi["speed_flow"] / fi["speed_weight"]) == (2, 1500.0, 80.0)
    b = roads.sweep_grid(obs([dict(source="fi-digitraffic", site_id="1", lat=60.2, lon=24.6, measured_ts=t0 + 240,
                                   period_s=300, flow=2000.0, speed=60.0)], t0 + 300))     # same half hour
    d = roads.day_grid(pa.concat_tables([g, b]))
    assert d.schema == roads.GRID_ROAD
    fi_d = [r for r in d.to_pylist() if r["source"] == "fi-digitraffic"][0]
    assert fi_d["flow_veh_h"] == 1750.0 and fi_d["sites"] == 1.5
    s = roads.summary(d)
    assert s["be-vl-miv"]["heavy_share"] == 0.1 and s["fi-digitraffic"]["sites_mean"] == 1.5


def test_sweep_freshness(monkeypatch):
    now = 1796919600
    fresh = rs.site("hk-td", "X", 22.3, 114.2, now - 30, 30, 100.0)
    stale = rs.site("hk-td", "Y", 22.3, 114.2, now - 7200, 30, 100.0)
    monkeypatch.setattr(rs, "FETCHERS", {"hk-td": lambda: [fresh, stale], "us-mn-iris": lambda: 1 / 0})
    t, st = rs.sweep(["hk-td", "us-mn-iris"], sweep_ts=now)
    assert t.num_rows == 1 and st["sources"]["hk-td"]["stale_or_bad"] == 1
    assert st["sources"]["us-mn-iris"]["error"].startswith("ZeroDivisionError")


def test_german_index(tmp_path):
    import openpyxl

    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "csv-42191-b01"
    ws.append(["Statistik", "Gebiet", "Datum", "Kalenderwoche", "Wochentag", "Saisonbereinigung", "Indexwert"])
    for i in range(380):
        d = dt.datetime(2025, 11, 20) + dt.timedelta(days=i)
        ws.append(["x", "Deutschland insgesamt", d, 1, "Mo", "unbereinigt                        ", 90.0 + i % 7])
        ws.append(["x", "Deutschland insgesamt", d, 1, "Mo", "Kalender- und saisonbereinigt (KSB)", 95.0 + i / 1000])
    buf = io.BytesIO()
    wb.save(buf)
    t = roads.parse_de_index(buf.getvalue())
    assert t.schema == roads.INDEX_DE and t.num_rows == 380
    s = roads.de_index_summary(t)
    assert s["latest_date"] == "2026-12-04" and s["same_weekday_a_year_earlier"] is not None


def test_road_day_end_to_end(tmp_path):
    chunks = tmp_path / "chunks"
    chunks.mkdir()
    for minute in (17, 47):
        ts = int(dt.datetime(2026, 12, 10, 16, minute, tzinfo=dt.timezone.utc).timestamp())
        o = obs([dict(source="fi-digitraffic", site_id="1", lat=60.2, lon=24.6, measured_ts=ts - 60, period_s=300,
                      flow=1000.0 + minute, speed=80.0),
                 dict(source="nl-ndw", site_id="S1", lat=52.1, lon=4.5, measured_ts=ts - 60, period_s=60,
                      flow=1800.0, heavy=120.0, speed=90.0)], ts)
        stem = chunks / f"road-2026-12-10T16{minute:02d}"
        pq.write_table(o.filter(pa.compute.equal(o.column("source"), "fi-digitraffic")), f"{stem}-sites-open.parquet")
        pq.write_table(roads.sweep_grid(o), f"{stem}-grid.parquet")
        (chunks / f"{stem.name}-run.json").write_text(json.dumps({
            "sweep_ts": f"2026-12-10T16:{minute:02d}:00Z", "sources": {"fi-digitraffic": {"sites": 1},
                                                                       "nl-ndw": {"sites": 1}},
            "attribution": {"fi-digitraffic": "Digitraffic credit", "nl-ndw": "NDW credit"}}))
    args = type("A", (), {"date": dt.date(2026, 12, 10), "chunks": str(chunks), "out": str(tmp_path / "out")})
    st = cli.road_day(args)
    assert st["sweeps"] == 2 and st["public_rows"] == 2 and len(st["buckets_missing"]) == 46
    assert st["summary"]["nl-ndw"]["heavy_share"] == pytest.approx(0.067, abs=0.001)
    web = json.loads((tmp_path / "out/web/road/2026-12-10.json").read_text())
    assert web["mode"] == "road" and len(web["frames"]) == 2 and web["license"]["nl-ndw"] == "NDW credit"
