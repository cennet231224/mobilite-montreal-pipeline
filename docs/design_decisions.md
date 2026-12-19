# Architecture & Five Design Decisions (Sprint 2)

Diagram: [`docs/architecture.svg`](architecture.svg) (covers the end-to-end bronze → silver → gold flow and planned GCP Path A / Path B orchestration).

Below are the five main design decisions in the Mobilité Montréal pipeline, along with the alternative we rejected and why.

---

### 1. Three-store split: MongoDB for raw JSON and logs, Parquet for Silver rides, PostgreSQL for Gold marts
- Decision: Store raw Open-Meteo payloads, file manifests (`sha256`, detected era), DQ logs, and run history in MongoDB Atlas; write cleaned rides as partitioned `season=/month=` Parquet files; and load aggregated Gold marts plus `ops.*` projection tables into Neon PostgreSQL.
- Rejected alternative: Storing 30M+ ride rows inside MongoDB or loading raw ride-level CSV dumps directly into Neon PostgreSQL.
- Why: Weather JSON and operational logs have nested, evolving fields that map naturally to MongoDB documents, while 30M+ flat ride rows would exceed both MongoDB Atlas M0 (512 MB) and Neon (512 MB) free-tier limits. Columnar Parquet keeps Silver fast to re-aggregate locally, and Neon (179.67 MB for three full seasons) stays dedicated to clean SQL marts.

### 2. Fail fast on unknown CSV schemas (`SchemaDriftError`) instead of guessing or skipping
- Decision: `src/schema_registry.py` validates required header fingerprints (`era_a`, `era_b`, `era_c`) and halts the run (exit 1) whenever an unrecognized header arrives.
- Rejected alternative: Auto-mapping similar column names or skipping unknown files and continuing.
- Why: Guessing columns or skipping files hides upstream breaks and creates plausible-looking wrong numbers (for example, reading 2022+ epoch milliseconds as local Montréal time instead of UTC shifts hourly peaks by 4–5 hours). Stopping with exit 1 makes the scheduler surface the break before marts are corrupted.

### 3. Idempotent delete-insert by `(season, month)` instead of append-only loads
- Decision: Each Gold mart load deletes existing rows for the active `(season, month)` (or `season` in `gold.hourly_profile`) and inserts freshly aggregated rows inside one transaction; `ops.*` tables carry `source_doc_id` and `loaded_at` provenance.
- Rejected alternative: `if_exists="append"` loads without deleting, or row-by-row `ON CONFLICT` upserts across 30M+ raw rides.
- Why: Append-only loads double counts whenever a month is re-run or backfilled. Partition-level delete-insert keeps before/after row counts identical on retries while keeping Neon loads fast (~181k `station_day` rows per season on average instead of 13M row-level upserts).

### 4. Normalize `era_c` station names (`name:<norm_name>`) rather than guessing pre-2022 numeric IDs
- Decision: Pre-2022 rides keep `code:<id>` joined from the station lookup file, while 2022+ rides (`era_c`, which drop station IDs) use `name:<norm_name>` after accent stripping, `métro`/`st-`/`ste-` standardization, and lowercasing.
- Rejected alternative: Matching 2022+ station names back to 2021 numeric codes by GPS proximity or fuzzy string similarity.
- Why: Stations relocate, split, or get renamed between seasons; guessing codes would quietly merge distinct docks or misassign trips. Keeping `code:` and `name:` separate makes the 2022 key break explicit in `gold.station_day` and `ops.drift_report` (`start_station_mix` PSI = 1.77).

### 5. Flag distribution drift with PSI (0.10 / 0.25) instead of KS p-values alone, and keep `NULL` for missing `is_member`
- Decision: Log KS p-values for reference, use Population Stability Index (<0.10 stable, 0.10–0.25 moderate, >=0.25 major) for alerts, and keep `member_share` as SQL `NULL` after 2021.
- Rejected alternative: Triggering alerts on KS p < 0.01, or replacing missing `is_member` flags with 0.
- Why: With 200,000 sampled rides per season, KS returns p ~ 1e-17 even when median duration shifts from 10.5 to 10.6 minutes (PSI = 0.0019, stable). Writing `member_share = 0` after 2021 would misreport zero members instead of showing that the column is unavailable.
