# Executive Summary — Mobilité Montréal Data Platform (Sprint 2)

Prepared for: Director of Urban Mobility, City of Montréal  
Prepared by: Cennet Yelbay (2081836) · Data Engineering (Sprint 2)  
Scope: Automated monthly BIXI trip and Montréal weather pipeline (2021, 2023, 2024 — 30.0M validated rides)

---

## What the platform delivers every month
Each monthly run loads raw BIXI trip exports and hourly Montréal weather from Open-Meteo without manual spreadsheet work, standardizes and validates every trip, and updates five PostgreSQL tables (`gold.daily_rides`, `gold.hourly_profile`, `gold.station_day`, `gold.weather_daily`, `gold.weather_hourly`) along with operational audit tables. Re-running any month produces identical table counts, giving analysts and upcoming forecasting models one consistent source of truth.

## What the platform watches automatically
- Format changes: Known BIXI file schemas (pre-2022 and 2022+) are mapped automatically; an unexpected header halts the job immediately (exit 1) before bad data reaches marts.
- Data quality gates and repair log: Invalid timestamps, trips shorter than 1 minute or longer than 2 hours, stray GPS coordinates, and duplicate trips are counted per file and checked with strict schema gates.
- Season-over-season drift: Flags missing-field breaks (such as `is_member` disappearing in 2022) and distribution shifts in duration, hourly profile, station mix, and daily volume.

## Key findings from 2021–2024 real data
- Ridership growth: Validated volume increased 76%, from 24,802 rides/day in 2021 to 43,650 rides/day in 2023.
- Stable rider timing: Median duration (10.5–10.8 minutes) and evening rush-hour peak (17:00) stayed steady across 2021, 2023, and 2024 (PSI < 0.02).
- Winter expansion in 2024: The 18.4% drop in annual mean daily rides (43,650 to 35,597) reflects year-round service across 366 days in 2024 (including lower-volume January–March winter riding) rather than a drop in warm-weather demand.

## What the platform cannot yet answer — and what to request from BIXI
The current tables cannot separate subscriber trips from casual trips after 2021, trace a station continuously across the 2022 ID-to-name break, distinguish e-bikes from regular bikes, or separate zero demand from empty/full stations. Requesting four fields from BIXI would close these gaps:
1. A native ride ID (avoids MD5 hash collisions when two riders start and end at the same stations and second).
2. Persistent station IDs for 2022+ files (allows multi-year station tracking across 2022).
3. Bike type (classic vs. electric) and member/casual flag (supports fleet and commuter planning).
4. Station dock capacity and availability logs (distinguishes low demand from empty or full docks).
