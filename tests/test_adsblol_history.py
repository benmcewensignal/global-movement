import datetime as dt
import gzip
import io
import math
import tarfile

import orjson
import pyarrow.parquet as pq
import pytest

from movement.adapters import adsblol_history as a
from movement.schema import TRACKS_AIR

DAY = dt.date(2026, 12, 9)
DAY_START = 1796774400  # 2026-12-09 00:00 UTC


def pt(t, lat, lon, alt=10000, gs=400.0, flags=0, ac=None, src="adsb_icao"):
    return [t, lat, lon, alt, gs, 90.0, flags, 0, ac, src, alt, None, None, None]


def blob(trace, icao="abc123", **extra):
    d = {"icao": icao, "timestamp": float(DAY_START), "trace": trace, "t": "B738",
         "r": "G-TEST", "dbFlags": 0, **extra}
    return gzip.compress(orjson.dumps(d))


def test_day_start_constant():
    assert DAY_START == int(dt.datetime(2026, 12, 9, tzinfo=dt.timezone.utc).timestamp())


def test_one_sample_per_minute_takes_first_point():
    trace = [pt(t, 51.0 + t / 1000, 0.0) for t in range(0, 180, 10)]
    p = a.parse_trace(blob(trace), DAY_START)
    assert p["minute"].tolist() == [0, 1, 2]
    assert p["lat"][1] == pytest.approx(51.06, abs=1e-5)  # first point in minute 1 is t=60
    assert not p["interpolated"].any()


def test_short_gap_is_interpolated():
    trace = [pt(0, 50.0, 0.0), pt(200, 50.3, 0.3)]  # about 200 m/s
    p = a.parse_trace(blob(trace), DAY_START)
    assert p["minute"].tolist() == [0, 1, 2, 3]
    assert p["interpolated"].tolist() == [False, True, True, False]
    assert p["lat"][1] == pytest.approx(50.09, abs=1e-4)  # 60/200 of the way
    assert p["lon"][2] == pytest.approx(0.18, abs=1e-4)
    assert math.isnan(p["speed_mps"][1])


def test_long_gap_is_left_unobserved():
    trace = [pt(0, 50.0, 0.0), pt(1000, 51.0, 1.0)]
    p = a.parse_trace(blob(trace), DAY_START)
    assert p["minute"].tolist() == [0, 16]


def test_new_leg_is_not_bridged():
    trace = [pt(0, 50.0, 0.0), pt(200, 50.3, 0.3, flags=2)]
    p = a.parse_trace(blob(trace), DAY_START)
    assert p["minute"].tolist() == [0, 3]


def test_interpolation_across_antimeridian():
    trace = [pt(0, 0.0, 179.9), pt(120, 0.0, -179.9)]
    p = a.parse_trace(blob(trace), DAY_START)
    assert p["minute"].tolist() == [0, 1, 2]
    assert abs(p["lon"][1]) == pytest.approx(180.0, abs=0.01)


def test_ground_altitude_and_units():
    trace = [pt(0, 51.47, -0.45, alt="ground", gs=10.0), pt(60, 51.48, -0.44, alt=1000, gs=150.0)]
    p = a.parse_trace(blob(trace), DAY_START)
    assert p["on_ground"].tolist() == [True, False]
    assert math.isnan(p["alt_m"][0])
    assert p["alt_m"][1] == pytest.approx(304.8)
    assert p["speed_mps"][1] == pytest.approx(150 * 0.514444, rel=1e-5)


def test_callsign_and_category_carry():
    ac = {"flight": "BAW123  ", "category": "A3"}
    trace = [pt(0, 51.0, 0.0), pt(60, 51.1, 0.1, ac=ac), pt(120, 51.2, 0.2)]
    p = a.parse_trace(blob(trace), DAY_START)
    assert p["callsign"] == ["BAW123", "BAW123", "BAW123"]
    assert p["category"] == "A3"


def test_points_outside_day_are_dropped():
    trace = [pt(-30, 51.0, 0.0), pt(10, 51.0, 0.0), pt(86_410, 51.0, 0.0)]
    p = a.parse_trace(blob(trace), DAY_START)
    assert p["minute"].tolist() == [0]


def test_empty_trace_returns_none():
    assert a.parse_trace(blob([]), DAY_START) is None


def test_build_table_matches_schema():
    p1 = a.parse_trace(blob([pt(0, 51.0, 0.0), pt(60, 51.1, 0.1)], icao="aaa111"), DAY_START)
    p2 = a.parse_trace(blob([pt(0, 40.0, -73.0, alt="ground")], icao="~bbb222", t=None), DAY_START)
    t = a.build_table([p1, p2], DAY_START)
    assert t.schema.equals(TRACKS_AIR)
    assert t.num_rows == 3
    assert t.column("entity_id").to_pylist() == ["aaa111", "aaa111", "~bbb222"]
    assert t.column("type_code").to_pylist() == ["B738", "B738", None]
    assert t.column("moving").to_pylist() == [True, True, False]
    assert str(t.column("ts")[1]) .startswith("2026-12-09 00:01:00")


def _tar(members: dict[str, bytes]) -> bytes:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tar:
        for name, data in members.items():
            info = tarfile.TarInfo(name)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    return buf.getvalue()


def test_ingest_stream_end_to_end(tmp_path):
    data = _tar({
        "./LICENSE-ODbL.txt": b"licence",
        "./traces/11/trace_full_aaa111.json": blob([pt(0, 51.0, 0.0), pt(60, 51.1, 0.1)], icao="aaa111"),
        "./traces/22/trace_full_bbb222.json": blob([pt(0, 40.0, -73.0)], icao="bbb222"),
        "./traces/33/trace_full_ccc333.json": b"not gzip, not json",
    })
    out = tmp_path / "tracks.parquet"
    stats = a.ingest_stream(io.BytesIO(data), DAY, str(out), workers=1)
    assert stats["files"] == 3 and stats["errors"] == 1
    assert stats["rows"] == 3 and stats["aircraft"] == 2
    t = pq.read_table(out)
    assert sorted(set(t.column("entity_id").to_pylist())) == ["aaa111", "bbb222"]


def test_release_tag():
    assert a.release_tag(DAY) == "v2026.12.09-planes-readsb-prod-0"


def test_single_position_jump_is_dropped():
    trace = [pt(t, 51.0, -0.01 * t / 10, alt=30000) for t in range(0, 300, 10)]
    trace[12] = pt(120, 0.0, 0.0, alt=30000)  # a decoder glitch at null island
    p = a.parse_trace(blob(trace), DAY_START)
    assert p["jumps_dropped"] == 1
    assert p["lat"].min() > 50  # nothing near (0, 0)
    assert p["minute"].tolist() == [0, 1, 2, 3, 4]


def test_bad_first_position_is_recovered():
    trace = [pt(0, -89.99, 148.9)] + [pt(t, 51.0, 0.0 + 0.002 * t) for t in range(10, 200, 10)]
    p = a.parse_trace(blob(trace), DAY_START)
    assert p["lat"].min() > 50
    assert p["jumps_dropped"] == 1


def test_two_transponders_sharing_an_address_keep_one_stream():
    trace = []
    for i, t in enumerate(range(0, 600, 30)):
        trace.append(pt(t, 31.5, -110.7) if i % 2 == 0 else pt(t, -25.5, 28.2))
    p = a.parse_trace(blob(trace), DAY_START)
    assert set(map(round, p["lat"].tolist())) == {32}  # only the first stream survives
    assert p["jumps_dropped"] == 10


def test_fast_but_possible_flight_is_kept():
    # 300 m/s, a strong jet stream: 0.27 degrees of longitude per minute at 0 lat
    trace = [pt(m * 60, 0.0, 0.1617 * m) for m in range(10)]
    p = a.parse_trace(blob(trace), DAY_START)
    assert p["jumps_dropped"] == 0 and len(p["minute"]) == 10
