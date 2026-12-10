"""File layout and parquet settings.

Everything is a plain parquet file under one root, one file per layer, mode
and day:

    <root>/tracks/<mode>/<YYYY-MM-DD>.parquet     one row per entity per minute
    <root>/grid/<mode>/<YYYY-MM-DD>.parquet       H3 cell x time bucket sums
    <root>/coverage/<mode>/<YYYY-MM-DD>.parquet   cells the sensors saw at all
    <root>/web/<mode>/<YYYY-MM-DD>.json           compact frames for the map
    <root>/sites/road/<YYYY-MM-DD>.parquet        road sensor readings, one row per site per sweep
    <root>/web/air/<YYYY-MM-DD>-trips-large.json  airliner flight paths for the globe
    <root>/web/air/<YYYY-MM-DD>-trips-other.json  all other flight paths

The root can be a local folder or a downloaded set of release assets; DuckDB
reads the files directly, e.g.
    SELECT * FROM read_parquet('out/grid/*/*.parquet', union_by_name=true)
"""

from __future__ import annotations

import datetime as dt
import os

import pyarrow as pa

LAYERS = ("tracks", "grid", "coverage", "web", "sites")


def parquet_options(schema: pa.Schema) -> dict:
    """Dictionary encoding only for string columns, byte-stream-split for
    floats. On real track data this is about 20% smaller than the defaults."""
    dict_cols = [f.name for f in schema if pa.types.is_dictionary(f.type) or pa.types.is_string(f.type)]
    float_cols = [f.name for f in schema if pa.types.is_floating(f.type)]
    return {
        "compression": "zstd",
        "compression_level": 6,
        "use_dictionary": dict_cols,
        "use_byte_stream_split": float_cols or False,
    }


def path(root: str, layer: str, mode: str, day: dt.date, ext: str = "parquet", suffix: str = "") -> str:
    if layer not in LAYERS:
        raise ValueError(f"unknown layer {layer}")
    p = os.path.join(root, layer, mode, f"{day.isoformat()}{suffix}.{ext}")
    os.makedirs(os.path.dirname(p), exist_ok=True)
    return p
