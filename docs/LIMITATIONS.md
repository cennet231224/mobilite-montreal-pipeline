# Platform Limitations — Mobilité Montréal (Sprint 2)

This note documents what the Gold marts (`gold.daily_rides`, `gold.hourly_profile`, `gold.station_day`, `gold.weather_daily`, `gold.weather_hourly`) cannot answer and why, based on running the pipeline across three real BIXI seasons (2021, 2023, 2024 — 30.6M raw rides, 30.0M Silver rows) and Open-Meteo hourly weather.

## 1. No member vs. casual breakdown after 2021
- Missing data: BIXI removed the `is_member` column starting in 2022 (`era_c`).
- Effect on marts: In `gold.daily_rides`, `member_share` is populated for 2021 (221 of 221 days) and strictly `NULL` for 2023 (0 of 264) and 2024 (0 of 366). Analysts cannot separate subscriber demand from single-trip users after 2021.

## 2. No persistent station ID across the 2022 schema break
- Missing data: Pre-2022 files (`era_a`, `era_b`) use numeric IDs (`code:<id>`) joined to a station lookup CSV, whereas 2022+ files (`era_c`) drop numeric IDs and carry only station names (`name:<norm_name>`) plus per-ride coordinates.
- Effect on marts:
  - `gold.station_day` cannot join a station's 2021 history to 2023–2024 without heuristic matching.
  - This key change drives the high `start_station_mix` PSI (1.77) between 2021 and 2023.
  - Minor spelling changes in a station's label in `era_c` split one physical dock across multiple `station_key` rows.

## 3. No native trip ID from BIXI
- Missing data: None of the open BIXI CSV exports include a native unique ride identifier.
- Effect on Silver: `schema_registry.ride_id()` hashes `(start_ts, end_ts, start_station_key, end_station_key)`. Two separate trips leaving and arriving at the same stations within the exact same timestamp collide and the second row is dropped as a duplicate.

## 4. No bike type (classic vs. e-bike) or dock capacity data
- Missing data: Trip exports do not distinguish electric bikes from classic bikes and provide no station dock capacity or empty/full status snapshots.
- Effect on analysis:
  - Shifts in trip duration caused by e-bike growth cannot be isolated from behavior changes.
  - Zero departures in `gold.station_day` could mean either zero demand or an empty dock; zero arrivals could mean zero returns or a full station.

## 5. Incomplete start/end fields in real `era_c` exports
- Observed in 2023 and 2024 CSVs:
  - 3,835 rows (2023) and 1,222 rows (2024) lack `STARTSTATIONNAME` — dropped in Silver because `gold.station_day` requires a valid departure key.
  - 65,781 rows (2023) and 72,413 rows (2024) lack `ENDSTATIONNAME` — kept in Silver with `end_station_key = NULL` (counted in `daily_rides`, excluded from `station_day` arrivals).
  - 60,706 rows (0.53% in 2023) and 71,129 rows (0.55% in 2024) have missing `ENDTIMEMS` — kept with `duration_sec = NULL`.

## 6. Seasonality shift (2023 vs. 2024) and single-point weather
- Winter calendar expansion: 2023 spans 264 operating days (April–December), whereas 2024 covers all 366 days including January–March winter service. Comparing raw annual averages (43,650 -> 35,597 rides/day, -18.4%) mixes winter expansion with demand, so analysts should compare matched months (such as May–October). Because `run_pipeline` defaults to April–November (`SEASON_MONTHS`), we backfilled the five winter weather months (2023-12, 2024-01 to 2024-03, 2024-12) so every operating day has matching weather.
- Single weather coordinate: Open-Meteo is fetched at one Montréal point (45.5088, -73.5878), so local rain or wind differences across neighborhoods are not captured.

## 7. Sample zip absence and pending cloud deployment
- Real data + unit tests: Because `sprint2_sample_data.zip` was not included in the shared folder, synthetic defects such as `start_latlon_swapped` and `end_before_start` had 0 occurrences in the real CSVs and are verified via `tests/test_pipeline.py` instead.
- Deployment status: Local + MongoDB Atlas + Neon PostgreSQL runs are complete and verified; scheduled GCP deployment (Path A VM + cron and Path B Cloud Run Job + Scheduler) and fresh-clone validation remain to be executed next.
