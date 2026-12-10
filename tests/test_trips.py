import datetime as dt
import gzip

import numpy as np
import orjson
import pytest

from movement import trips as T
from movement.adapters import adsblol_history as a

DAY = dt.date(2026, 12, 9)
DAY_START = 1796774400


def _trace(icao, pts, cat="A3", callsign="TST1", typ="B738"):
    tr = []
    for i, (t, lat, lon, alt) in enumerate(pts):
        ac = {"category": cat, "flight": callsign} if i == 0 else None
        tr.append([t, lat, lon, alt, 350.0, 270.0, 0, 0, ac, "adsb_icao", alt, None, None, None])
    return gzip.compress(orjson.dumps({"icao": icao, "timestamp": float(DAY_START), "trace": tr, "t": typ}))


def _westbound(start_min, n, lon0, lat=50.0, step=0.15):
    return [((start_min + m) * 60, lat, lon0 - step * m, 35000) for m in range(n)]


@pytest.fixture
def tracks():
    # airliner seen for 20 minutes, unseen for two hours over the ocean, seen again
    ocean = _westbound(0, 20, -10.0) + _westbound(140, 20, -10.0 - 0.15 * 140)
    # airliner with a two-hour gap but almost no distance covered: two separate trips
    parked = _westbound(0, 20, 5.0, step=0.001) + _westbound(140, 20, 4.9, step=0.001)
    small = [(m * 60, 40.0, -73.0 + 0.01 * m, 3000) for m in range(15)]
    blip = [(0, 10.0, 10.0, 30000), (60, 10.0, 10.1, 30000)]  # under MIN_POINTS
    parsed = [
        a.parse_trace(_trace("aaa111", ocean), DAY_START),
        a.parse_trace(_trace("bbb222", parked, callsign="TST2"), DAY_START),
        a.parse_trace(_trace("ccc333", small, cat="A1", callsign="N123", typ="C172"), DAY_START),
        a.parse_trace(_trace("ddd444", blip, callsign="TST4"), DAY_START),
    ]
    return a.build_table(parsed, DAY_START)


def test_great_circle_endpoints_and_length():
    lat, lon, dist = T.great_circle(51.47, -0.45, 40.64, -73.78, [0.0, 0.5, 1.0])
    assert lat[0] == pytest.approx(51.47) and lon[-1] == pytest.approx(-73.78)
    assert dist / 1000 == pytest.approx(5540, rel=0.01)  # London to New York
    assert lat[1] > 51.47  # the great circle bows north


def test_ocean_gap_is_bridged_and_flagged(tracks):
    r = T.build(tracks, DAY)
    large = r["large"]
    assert large["n_trips"] == 3  # bridged ocean flight + two parked fragments
    first = int(large["trip_len"][0])
    inferred = (large["alt"][:first] & T.INFERRED_BIT) > 0
    # gap of 121 minutes, a point every 30 minutes -> 4 inferred points
    assert inferred.sum() == 4
    minutes = large["minute"][:first].astype(int)
    assert np.all(np.diff(minutes) >= 0)
    assert minutes[0] == 0 and minutes[-1] == 159
    assert r["stats"]["bridges"] == 1


def test_classes_and_tables(tracks):
    r = T.build(tracks, DAY)
    other = r["other"]
    assert other["n_trips"] == 1
    assert other["callsigns"][other["trip_callsign"][0]] == "N123"
    assert other["types"][other["trip_type"][0]] == "C172"
    assert sorted(r["large"]["callsigns"]) == ["", "TST1", "TST2"]  # blip dropped


def test_altitude_units(tracks):
    r = T.build(tracks, DAY)
    alt = (r["large"]["alt"] & 0x7F).astype(int) * 100
    assert alt.max() == 10700  # 35,000 ft is 10,668 m


def test_pack_roundtrip(tracks):
    r = T.build(tracks, DAY)
    buf = T.pack(r["large"], DAY, "adsblol", "large")
    u = T.unpack(buf)
    assert u["header"]["n_trips"] == r["large"]["n_trips"]
    for k in ("trip_len", "trip_callsign", "lon", "lat", "alt", "minute"):
        assert np.array_equal(u[k], r["large"][k]), k
    with pytest.raises(ValueError):
        T.unpack(b"XXXX" + buf[4:])
    j = T.unpack_json(T.pack_json(r["large"], DAY, "adsblol", "large"))
    assert np.array_equal(j["lon"], r["large"]["lon"])


def test_pack_roundtrip_across_antimeridian():
    trips = {"n_trips": 2, "trip_len": np.array([3, 2], np.uint16), "trip_callsign": np.array([1, 2], np.uint32),
             "trip_type": np.array([0, 0], np.uint16), "inferred_points": 0, "callsigns": ["", "A", "B"], "types": [""],
             "lon": np.array([32700, -32700, -32600, 100, -100], np.int16),
             "lat": np.array([10, 20, 30, -5, 5], np.int16), "alt": np.array([1, 2, 3, 4, 5], np.uint8),
             "minute": np.array([0, 30, 60, 1400, 1439], np.uint16)}
    u = T.unpack(T.pack(trips, DAY, "test", "large"))
    for k in ("lon", "lat", "alt", "minute"):
        assert np.array_equal(u[k], trips[k]), k


def test_densify_caps_time_between_points():
    s = np.arange(0, 7200, 60)  # two hours of one-minute samples
    idx = T._densify(np.array([0, len(s) - 1]), s, max_span=1800)
    assert np.diff(s[idx]).max() <= 1800
    assert idx[0] == 0 and idx[-1] == len(s) - 1


def test_long_straight_flight_keeps_points_every_half_hour():
    from movement.adapters import adsblol_history as a2
    pts = [(m * 60, 0.0, -40.0 + 0.12 * m, 36000) for m in range(180)]  # three hours due east
    t = a2.build_table([a2.parse_trace(_trace("eee555", pts, callsign="TST5"), DAY_START)], DAY_START)
    r = T.build(t, DAY)
    minutes = r["large"]["minute"].astype(int)
    assert np.diff(minutes).max() <= 30


def test_repeated_positions_are_dropped_and_hover_only_trips_removed():
    from movement.adapters import adsblol_history as a2
    stuck = [(m * 60, 51.0, -1.0 + (0.1 * m if m < 5 or m > 8 else 0.4), 3000) for m in range(12)]
    hover = [(m * 60, 52.0, 0.5, 500) for m in range(10)]
    t = a2.build_table([
        a2.parse_trace(_trace("fff666", stuck, callsign="TST6"), DAY_START),
        a2.parse_trace(_trace("ggg777", hover, cat="A7", callsign="HELI"), DAY_START),
    ], DAY_START)
    r = T.build(t, DAY)
    lg = r["large"]
    tid = np.repeat(np.arange(lg["n_trips"]), lg["trip_len"].astype(int))
    same = (tid[1:] == tid[:-1]) & (lg["lon"][1:] == lg["lon"][:-1]) & (lg["lat"][1:] == lg["lat"][:-1])
    assert not same.any()
    assert r["other"]["n_trips"] == 0  # the hovering helicopter never moves


def test_spoofed_jump_splits_the_trip_but_sparse_reception_does_not():
    from movement.adapters import adsblol_history as a2
    # sparse reception: real samples ~110 s apart land in consecutive minute buckets
    sparse = [(m * 60 + (55 if m % 2 else 0), 25.0, 50.0 + 0.0042 * (m * 60 + (55 if m % 2 else 0)) / 10, 36000)
              for m in range(20)]
    t1 = a2.build_table([a2.parse_trace(_trace("hhh888", sparse, callsign="TST8"), DAY_START)], DAY_START)
    assert T.build(t1, DAY)["large"]["n_trips"] == 1
    # a sustained spoofed run 300 km away, long enough to be accepted by the adapter
    run = [(m * 60, 25.0, 55.0 + 0.04 * m, 36000) for m in range(10)]
    run += [(m * 60, 27.7, 55.0 + 0.04 * m, 36000) for m in range(10, 20)]
    t2 = a2.build_table([a2.parse_trace(_trace("iii999", run, callsign="TST9"), DAY_START)], DAY_START)
    assert T.build(t2, DAY)["large"]["n_trips"] == 2
