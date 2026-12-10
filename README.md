# global-movement

One grid for movement across transport modes: air, sea, public transit and
roads, each collected by scheduled GitHub Actions into public releases.

## What runs today: air

Every day at 06:17 UTC (retrying at 12:17) a GitHub Action streams the previous day's
[adsb.lol](https://adsb.lol) history (about 3.6 GB: every position the
volunteer ADS-B network received) and publishes four layers as assets on a
release named `air-YYYY-MM-DD`:

| Layer | Contents | Size per day |
|---|---|---|
| `tracks` | One row per aircraft per minute: position, speed, altitude, callsign, type, operator | ~140 MB |
| `grid` | H3 resolution 4 cells (~1,770 km²) by 5-minute bucket: aircraft-minutes, airborne, large aircraft, speed | ~17 MB |
| `coverage` | H3 resolution 3 cells where the network saw anything that day | ~50 KB |
| `web` | Map frames (resolution 2, 30-minute buckets) | ~0.5 MB |
| `trips-large`, `trips-other` | Flight paths for the globe, airliner-size and other, gaps over the ocean joined along great circles and flagged as estimated | ~4.6 MB, ~3 MB |

First day processed, 9 December 2026: 72,713 aircraft tracked, 11,160
airborne at the 20:32 UTC peak, 4,082 at the 06:12 UTC low, network coverage
over 14% of the Earth's surface. A full day takes about 2.5 minutes on two
cores.

## What runs today: sea

Every half hour (at :07 and :37) a GitHub Action asks
[Open Waters AIS](https://openwaters.io/ais/) for every vessel heard in the
last 30 minutes, tile by 10-degree tile, and saves the sweep to a release
named `sea-YYYY-MM-DD`. After midnight UTC the day's sweeps are merged:

| Layer | Contents |
|---|---|
| `tracks-open` | One row per vessel per sweep: position, speed, course, type, class, name, destination, and the feed it came from. Only feeds whose terms allow republishing positions: BarentsWatch (NLOD 2.0), Digitraffic (CC BY 4.0) and volunteer stations (ODbL 1.0) |
| `grid` | H3 resolution 4 cells by half hour, from every usable feed: vessel-minutes, under way, cargo, tanker, passenger, fishing, speed |
| `coverage` | H3 resolution 3 cells where any vessel was heard that day |
| `web` | Map frames (resolution 2, 30-minute buckets) |
| `sea-<date>T<HHMM>-*` | The individual sweeps |

Open Waters merges several AIS feeds and labels each record with the feed of
its latest report, which sets what may be done with it:

- **AISHub** (most of the world's coverage) allows credited displays and
  derived statistics but not passing on positions. Its vessels are counted
  in `grid` and the map, and never written to a public file.
- **aisstream** has no published reuse terms, so vessels whose latest report
  came through it are left out entirely. That undercounts places where it is
  the quickest feed; each day's notes give the number. aisstream shuts down
  on 31 December 2026, after which most of those vessels arrive via other feeds.
- Feeds the licence page does not list (for example UDP feeders) are
  treated like AISHub: counted, not published.

Open Waters is free for personal use; commercial use needs a paid plan or a
contributed receiver. This is AIS from shore receivers only, so the open
ocean far from land is mostly empty.

## What runs today: transit

Every half hour (at :12 and :42) a GitHub Action reads every public GTFS
Realtime vehicle-position feed that needs no API key, about 690 of them,
listed from the [Transitland Atlas](https://github.com/transitland/transitland-atlas)
in `movement/data/transit_feeds.json` (rebuild with
`python -m movement.transit_feeds <atlas> movement/data/transit_feeds.json`).
It keeps vehicles that reported a position in the last 10 minutes and saves
the sweep to a release named `transit-YYYY-MM-DD`; after midnight the day's
sweeps are merged into the same layers as sea. Finland's passenger train
positions (Digitraffic) are added by hand.

A vehicle's kind (train, metro, tram, bus, ferry) comes from the route_type of
its route in the feed's timetable. A daily job downloads the timetables and
keeps a routes map on the `transit-meta` release. When a vehicle's route
can't be matched but at least 90% of the network's routes are one kind, it
takes that kind. Feeds that report only the stop a vehicle is at (New York's
subway) are placed at the stop's coordinates and flagged as interpolated.

Each feed keeps the licence the Atlas records for it:

- **Open** (a known open licence such as CC BY, ODbL, Etalab or NLOD, or
  redistribution explicitly allowed): positions published in `tracks-open`
  with the feed's attribution, and counted in `grid`.
- **Counts** (derived products allowed but redistribution not stated, or no
  licence recorded): counted in `grid`, positions never published.
- **Restricted** (derived products or redistribution not allowed): not used.

Coverage is whatever cities and countries publish open feeds: strong in
France, the Netherlands, Norway, Japan and parts of North America and
Australia, thin or absent elsewhere. None of these feeds carries freight
trains.

## What runs today: roads

There is no open worldwide road-traffic feed; global traffic data is
commercial and needs keys. What is open is government road sensors, so the
road layer reads every keyless feed that answers live, every half hour (at
:17 and :47), into releases named `road-YYYY-MM-DD`:

| Source | Network | Readings |
|---|---|---|
| Netherlands, NDW | national roads and many urban roads | flow by lane and vehicle length, speed, 1 min |
| Flanders, Meten in Vlaanderen | motorways | flow in five vehicle classes, speed, 1 min |
| France, Bison Futé DIR | national roads run by the state (not the toll motorways) | flow, speed, 6 min |
| Finland, Digitraffic TMS | national | flow and speed by direction, 5 min |
| Norway, Statens vegvesen | national | hourly volume by length range, about an hour late |
| Hong Kong, Transport Department | strategic and major roads | flow and speed by lane, 30 s |
| Minneapolis-St Paul, MnDOT IRIS | freeways | flow and speed per station, 30 s |

Roads enter the grid as flow cells: per H3 cell and half hour, sites
reporting, summed flow (vehicles per hour), heavy-vehicle flow where the
source splits by length or class, and flow-weighted speed. Summed flow
compares a source with itself over time; across countries it reflects how
densely each instruments its roads. Finland and Norway are published site by
site (`sites-open`); the others only as cell sums.

Germany's daily truck toll mileage index (Destatis with the Bundesbank and
BALM: distance driven by heavy lorries paying the motorway toll, 2021 = 100,
published weekly with a lag of five to twelve days) is refreshed daily on the
`road-index` release.

Street congestion where there are no sensors comes from buses: the transit
grid now carries the summed speed of moving buses (`bus_speed_sum_mps`,
`bus_speed_minutes`) per cell, so each city's bus speed can be compared with
its own history.

Tested and not used: England's WebTRIS (no key, but no recent data), Chicago's
traffic tracker (stopped in April 2026), New York's speeds (hours late),
Paris counters (a day late), Madrid (refuses the runner), Taiwan (times out),
Japan's national API (answers, needs a filtered query; not built yet).

## Design

- **Two kinds of data, one grid.** Things with an identity (aircraft, ships,
  trains) are kept as *tracks*. Everything is reduced to *grid* sums per H3
  cell per time bucket, which is where modes meet. Roads, which only exist
  as flow, will enter at the grid level.
- **Additive measures.** The grid stores sums (aircraft-minutes, airborne
  minutes), so cells roll up to coarser resolutions and buckets to longer
  intervals by addition. Mean concurrent aircraft = minutes / bucket length.
- **Coverage is explicit.** A cell missing from `coverage` is unknown, not
  empty. Each receiver sees a few hundred kilometres, so most of
  the open ocean is unobserved.
- **Implausible jumps are dropped.** A position more than 5 km from the
  last one at over 400 m/s is held back and only kept if the next few
  agree with it. This removes decoder glitches, two transponders sharing a
  default address, and most GPS spoofing (the Gulf, Myanmar, the Black Sea).
- **One sample per aircraft per minute.** The first position in each minute.
  Gaps of up to 5 minutes are interpolated and flagged (`interpolated`);
  longer gaps, or a gap across a detected landing, are left unobserved.
- **SI units in the spine** (metres, metres per second); adapters convert.
- Schemas: [`movement/schema.py`](movement/schema.py).

## Run it

```
pip install .
python -m movement air-day --date 2026-12-09 --out out
```

From GitHub: Actions, then `daily-air` (one date) or `backfill-air` (a date
range, up to 62 days). Days that already have a release are skipped;
`daily-air` with `force` set replaces one.

## Query it

Download a day's assets from its release, then with DuckDB:

```sql
-- mean airborne aircraft per hour, worldwide
SELECT strftime(ts, '%H') AS hour_utc, sum(moving_minutes) / 60 AS airborne
FROM 'air-2026-12-09-grid.parquet' GROUP BY 1 ORDER BY 1;

-- one aircraft's day
SELECT ts, lat, lon, alt_m, speed_mps, callsign
FROM 'air-2026-12-09-tracks.parquet' WHERE entity_id = 'a6d74e' ORDER BY ts;
```

## Known limits

- adsb.lol is a volunteer network and strongest in North America and Europe.
  On day one the busiest cells were around Phoenix (flight training), Los
  Angeles, Dallas and New York. Global totals reflect where receivers are.
- Rebroadcast sources (TIS-B, ADS-R) and MLAT positions are included and
  labelled in `pos_source`; they are under 4% of minutes.
- Airport ground vehicles (categories C0 to C2) are kept but never count as
  airborne.

- Sea counts are vessels heard in the 30 minutes before each sweep, not a
  continuous track. GitHub runs scheduled jobs late or skips them when busy,
  so some half-hours have no sweep; the day's notes list them.

## Data licence

Data derived from adsb.lol is under the
[Open Database License 1.0](https://opendatacommons.org/licenses/odbl/1-0/):
credit adsb.lol, and share any publicly used derived database under ODbL.
This repository is public, so its release assets are public ODbL databases.

Sea data comes from Open Waters AIS. Rows in `tracks-open` keep their feed:
BarentsWatch rows are under NLOD 2.0 (data delivered by BarentsWatch,
distributed by the Norwegian Coastal Administration), Digitraffic rows under
CC BY 4.0 (Fintraffic / digitraffic.fi; changed here by resampling to
half-hour sweeps and adding derived fields), volunteer rows under ODbL 1.0.
The compiled sea files are offered under ODbL 1.0. AISHub data appears only
as aggregate counts.

## Roadmap

1. **Air** (adsb.lol history), running.
2. **Sea** (Open Waters AIS, half-hourly sweeps), running.
3. **Rail and transit** (keyless GTFS Realtime feeds via the Transitland Atlas, half-hourly sweeps), running.
   Next: feeds that need a free key (UK Bus Open Data, Network Rail, Trafiklab, Swiss open data).
4. **Roads** (open government road sensors in seven places, Germany's truck toll index, bus speeds), running.
5. **Derived**: baselines per cell and hour of week, anomaly flags, a
   cross-modal freight index.
