"""Shared record schemas.

Every adapter emits rows in the TRACKS schema: one row per entity per minute.
Base columns are common to all modes. Each mode adds its own nullable
extension columns, and each mode is stored in its own files, so tables from
different modes can be combined with DuckDB's union_by_name.

Units are SI throughout the spine (metres, metres per second, degrees), so
adapters convert at the edge.

The GRID schema is the flow-cell layer: additive sums per H3 cell per time
bucket. Additive measures mean cells can be rolled up to coarser resolutions
and buckets to longer intervals by summing.
"""

import pyarrow as pa

KNOT_TO_MPS = 0.514444
FOOT_TO_M = 0.3048

# One row per entity per minute.
TRACKS_BASE = [
    pa.field("ts", pa.timestamp("s", tz="UTC"), nullable=False),  # minute start
    pa.field("mode", pa.dictionary(pa.int8(), pa.string()), nullable=False),
    pa.field("entity_id", pa.dictionary(pa.int32(), pa.string()), nullable=False),
    pa.field("lat", pa.float32(), nullable=False),
    pa.field("lon", pa.float32(), nullable=False),
    pa.field("speed_mps", pa.float32()),
    pa.field("heading_deg", pa.float32()),
    pa.field("moving", pa.bool_()),  # air: airborne. other modes: speed above a threshold
    pa.field("interpolated", pa.bool_(), nullable=False),  # filled across a short gap
    pa.field("source", pa.dictionary(pa.int8(), pa.string()), nullable=False),
]

TRACKS_AIR_EXT = [
    pa.field("alt_m", pa.float32()),
    pa.field("callsign", pa.dictionary(pa.int32(), pa.string())),
    pa.field("registration", pa.dictionary(pa.int32(), pa.string())),
    pa.field("type_code", pa.dictionary(pa.int32(), pa.string())),
    pa.field("category", pa.dictionary(pa.int8(), pa.string())),  # ADS-B emitter category, e.g. A3
    pa.field("operator", pa.dictionary(pa.int32(), pa.string())),
    pa.field("db_flags", pa.uint8()),  # 1 military, 2 interesting, 4 PIA, 8 LADD
    pa.field("pos_source", pa.dictionary(pa.int8(), pa.string())),  # adsb_icao, mlat, tisb...
]

TRACKS_AIR = pa.schema(TRACKS_BASE + TRACKS_AIR_EXT)

# Flow-cell layer. All measures are sums, so they roll up by addition.
GRID = pa.schema([
    pa.field("ts", pa.timestamp("s", tz="UTC"), nullable=False),  # bucket start
    pa.field("bucket_min", pa.int16(), nullable=False),
    pa.field("res", pa.int8(), nullable=False),  # H3 resolution
    pa.field("cell", pa.uint64(), nullable=False),
    pa.field("mode", pa.string(), nullable=False),
    pa.field("entity_minutes", pa.int32(), nullable=False),  # mean concurrent = this / bucket_min
    pa.field("moving_minutes", pa.int32(), nullable=False),
    pa.field("large_minutes", pa.int32()),  # air: categories A3 to A5 (airliner size)
    pa.field("speed_sum_mps", pa.float64()),  # mean speed = this / minutes with a speed
    pa.field("speed_minutes", pa.int32()),
    pa.field("entities", pa.int32()),  # distinct entities; NOT additive, informational only
])

# Where the sensor network saw anything at all. A cell absent from coverage
# is unknown, not empty.
COVERAGE = pa.schema([
    pa.field("date", pa.date32(), nullable=False),
    pa.field("res", pa.int8(), nullable=False),
    pa.field("cell", pa.uint64(), nullable=False),
    pa.field("mode", pa.string(), nullable=False),
    pa.field("entity_minutes", pa.int32(), nullable=False),
    pa.field("entities", pa.int32(), nullable=False),
    pa.field("first_ts", pa.timestamp("s", tz="UTC")),
    pa.field("last_ts", pa.timestamp("s", tz="UTC")),
])

LARGE_AIR_CATEGORIES = ("A3", "A4", "A5")

# Sea rows come from 30-minute sweeps of last known positions, so there is one
# row per vessel per sweep rather than per minute (see movement/sea.py).
TRACKS_SEA_EXT = [
    pa.field("sog_kn", pa.float32()),  # as delivered; speed_mps is derived from it
    pa.field("true_heading", pa.float32()),  # heading_deg holds course over ground
    pa.field("nav_status", pa.int8()),
    pa.field("ship_type", pa.int16()),  # AIS ship and cargo type code
    pa.field("ship_class", pa.dictionary(pa.int8(), pa.string())),  # cargo, tanker, passenger...
    pa.field("vessel_name", pa.dictionary(pa.int32(), pa.string())),
    pa.field("callsign", pa.dictionary(pa.int32(), pa.string())),
    pa.field("imo", pa.int64()),
    pa.field("length_m", pa.float32()),
    pa.field("draught_m", pa.float32()),
    pa.field("destination", pa.dictionary(pa.int32(), pa.string())),
    pa.field("flag", pa.dictionary(pa.int16(), pa.string())),
    pa.field("feed", pa.dictionary(pa.int16(), pa.string())),  # upstream feed, which sets reuse terms
]

TRACKS_SEA = pa.schema(TRACKS_BASE + TRACKS_SEA_EXT)

# Sea grid adds per-class sums. large_minutes is cargo plus tanker for sea.
GRID_SEA = pa.schema(list(GRID) + [
    pa.field("cargo_minutes", pa.int32()),
    pa.field("tanker_minutes", pa.int32()),
    pa.field("passenger_minutes", pa.int32()),
    pa.field("fishing_minutes", pa.int32()),
])
