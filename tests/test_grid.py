import datetime as dt
import gzip

import orjson
import pyarrow.compute as pc
import pytest
from h3.api import basic_int as h3i

from movement import frames, grid
from movement.adapters import adsblol_history as a

DAY = dt.date(2026, 12, 9)
DAY_START = 1796774400


def _trace(icao, points, cat="A3"):
    tr = []
    for i, (t, lat, lon, alt) in enumerate(points):
        ac = {"category": cat, "flight": icao.upper()} if i == 0 else None
        tr.append([t, lat, lon, alt, 300.0, 90.0, 0, 0, ac, "adsb_icao", alt, None, None, None])
    return gzip.compress(orjson.dumps({"icao": icao, "timestamp": float(DAY_START), "trace": tr}))


@pytest.fixture
def tracks():
    parsed = [
        # two airliners sitting in the same res-4 cell over London for 10 minutes
        a.parse_trace(_trace("aaa111", [(m * 60, 51.5, -0.12, 30000) for m in range(10)]), DAY_START),
        a.parse_trace(_trace("bbb222", [(m * 60, 51.5, -0.12, 31000) for m in range(10)]), DAY_START),
        # a light aircraft on the ground in New York for 5 minutes
        a.parse_trace(_trace("ccc333", [(m * 60, 40.64, -73.78, "ground") for m in range(5)], "A1"), DAY_START),
        # a short gap that gets one interpolated minute
        a.parse_trace(_trace("ddd444", [(0, 35.0, 139.0, 20000), (120, 35.1, 139.1, 20000)]), DAY_START),
    ]
    return a.build_table(parsed, DAY_START)


def test_grid_sums(tracks):
    g = grid.grid_from_tracks(tracks, res=4, bucket_min=5)
    london = h3i.latlng_to_cell(51.5, -0.12, 4)
    rows = [r for r in g.to_pylist() if r["cell"] == london]
    assert [r["entity_minutes"] for r in rows] == [10, 10]  # two 5-minute buckets x two aircraft
    assert all(r["large_minutes"] == 10 and r["entities"] == 2 for r in rows)
    ny = [r for r in g.to_pylist() if r["cell"] == h3i.latlng_to_cell(40.64, -73.78, 4)]
    assert ny[0]["entity_minutes"] == 5 and ny[0]["moving_minutes"] == 0
    assert pc.sum(g["entity_minutes"]).as_py() == tracks.num_rows


def test_rollup_conserves_and_maps_to_parents(tracks):
    g = grid.grid_from_tracks(tracks, res=4, bucket_min=5)
    r = grid.rollup(g, res=2, bucket_min=30)
    assert pc.sum(r["entity_minutes"]).as_py() == pc.sum(g["entity_minutes"]).as_py()
    assert set(r["res"].to_pylist()) == {2}
    london2 = h3i.cell_to_parent(h3i.latlng_to_cell(51.5, -0.12, 4), 2)
    assert london2 in set(r["cell"].to_pylist())
    assert r["entities"].null_count == r.num_rows


def test_rollup_rejects_finer_target(tracks):
    g = grid.grid_from_tracks(tracks, res=4, bucket_min=5)
    with pytest.raises(ValueError):
        grid.rollup(g, res=5, bucket_min=5)
    with pytest.raises(ValueError):
        grid.rollup(g, res=3, bucket_min=7)


def test_coverage_ignores_interpolated(tracks):
    c = grid.coverage_from_tracks(tracks, DAY, res=3)
    assert pc.sum(c["entity_minutes"]).as_py() == tracks.num_rows - 1  # one interpolated row
    assert c.num_rows >= 3


def test_web_export_shape(tracks):
    g = grid.grid_from_tracks(tracks, res=4, bucket_min=5)
    c = grid.coverage_from_tracks(tracks, DAY, res=3)
    w = frames.export(tracks, g, c, DAY, source="adsblol", res=2, bucket_min=30)
    assert len(w["cells"]) == len(w["boundaries"])
    assert all(len(b) == 12 for b in w["boundaries"])  # hexagons: 6 lng/lat pairs
    assert w["summary"]["aircraft_tracked"] == 4
    assert w["summary"]["airborne_peak"] == 3
    f0 = w["frames"][0]
    assert len(f0["i"]) == len(f0["a"]) == len(f0["l"])
    # two airliners for 10 of 30 minutes -> mean concurrent 0.67 -> stored as 7 (x10)
    london2 = format(h3i.cell_to_parent(h3i.latlng_to_cell(51.5, -0.12, 4), 2), "x")
    k = f0["i"].index(w["cells"].index(london2))
    assert f0["a"][k] == 7
