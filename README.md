# Sprint 2 · Data Engineer — Mobilité Montréal: BIXI + Weather Pipeline

**420-977-VA · AI Development Project · LEA.EU Data Science & AI · Vanier College**  
**Instructor:** Steve Ataky, Ph.D.  
**Student:** Cennet Yelbay (`2081836`)

This pipeline ingests BIXI Montréal open trip history (three incompatible CSV formats since 2014) and hourly Montréal weather from the Open-Meteo archive API, lands raw files and documents in **Bronze** (local/GCS + MongoDB Atlas), standardizes and validates rides in **Silver** (`season=/month=` Parquet + `pandera` gates), loads idempotent marts into **Gold** (Neon PostgreSQL), and tracks schema, KPI continuity, and distribution drift across seasons.

---

## Repository contents

```text
├── README.md · requirements.txt · .env.example · Dockerfile · .dockerignore · .gitignore · pyproject.toml
├── src/
│   ├── config.py            paths, env loading, Montréal constants, SILVER_COLUMNS
│   ├── storage.py           MongoDB Atlas (with certifi TLS) or JSONL fallback · Neon PostgreSQL (psycopg3) or SQLite fallback
│   ├── schema_registry.py   era detection (era_a / era_b / era_c), adapters → uniform Silver schema, SchemaDriftError
│   ├── bronze.py            file manifest (sha256), Open-Meteo fetch, weather_raw, pipeline_runs log
│   ├── silver.py            cleaning rules with counts, pandera hard gates, partitioned Parquet, weather tidy-up
│   ├── gold.py              idempotent marts (daily_rides, hourly_profile, station_day, weather_daily, weather_hourly, ops.*)
│   ├── drift.py             schema drift · KPI continuity · PSI/KS distribution drift → ops.drift_report
│   ├── run_pipeline.py      CLI orchestrator (exit 0 ok / 1 stopped)
│   └── download_bixi.py     discovers season zips on bixi.com, downloads and registers them
├── sql/schema.sql           PostgreSQL DDL for gold and ops schemas
├── tests/test_pipeline.py   pytest unit tests (8 passed, 1 instructor-only ground-truth test skipped)
├── notebooks/
│   ├── 00_student_template.ipynb
│   └── pipeline_walkthrough.ipynb
└── docs/
    ├── architecture.svg · design_decisions.md · LIMITATIONS.md · executive_summary.md · deploy_guide.md
    └── Sprint2_Brief_Mobilite_Montreal.pdf · Sprint2_Roadmap_interactive.html
```

---

## Run from a fresh clone

```bash
python3.12 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

cp .env.example .env
# Fill MONGODB_URI (MongoDB Atlas) and DATABASE_URL (Neon PostgreSQL) in .env.
# Leave both empty to run fully locally using JSONL + SQLite fallbacks.

# Create Postgres schemas once (optional if using SQLite fallback)
psql "$DATABASE_URL" -f sql/schema.sql

# Run unit tests
pytest -q

# Download real BIXI seasons spanning the 2022 format break (2021, 2023, 2024)
python -m src.download_bixi --seasons 2021 2023 2024

# Process each season + compute drift reports (2021→2023 and 2023→2024)
python -m src.run_pipeline --season 2021
python -m src.run_pipeline --season 2023 --drift 2021 2023
python -m src.run_pipeline --season 2024 --drift 2023 2024

# Open the executed walkthrough notebook
jupyter lab notebooks/pipeline_walkthrough.ipynb
```

> **Sample data note:** `sprint2_sample_data.zip` was not included in the shared package, so the pipeline was validated end-to-end on three full real BIXI seasons (`2021`, `2023`, `2024` — ~30.6M raw rides → ~30.0M Silver rows) alongside synthetic gate and schema-drift tests in `tests/test_pipeline.py`. If `sprint2_sample_data.zip` is placed under `data/`, `python -m src.run_pipeline --sample --drift 2021 2023` also runs without changes.

---

## GCP Deployment (Path A & Path B)

Deployment steps follow [`docs/deploy_guide.md`](docs/deploy_guide.md). *(Comparison table below will be completed with observed results after deploying both GCP paths in the final sprint step.)*

| | Path A (Compute Engine VM + cron) | Path B (Cloud Run Job + Scheduler) |
|---|---|---|
| Steps done by hand | *Pending GCP deployment* | *Pending GCP deployment* |
| Time to redeploy after a code change | *Pending GCP deployment* | *Pending GCP deployment* |
| What runs when nothing is scheduled (and cost) | *Pending GCP deployment* | *Pending GCP deployment* |
| Where the secrets live | `.env` on VM (`chmod 600`) | Google Secret Manager |
| How you know a run failed | *Pending GCP deployment* | *Pending GCP deployment* |
| What breaks if host Python changes | *Pending GCP deployment* | *Pending GCP deployment* |

---

## Privacy & Law 25

- **Personal data in this project:** **None.** Neither BIXI Montréal open trip files nor Open-Meteo hourly weather responses contain names, emails, account numbers, payment data, or user identifiers.
- **What would change if rides carried a `user_id`:**
  1. **Pseudonymization at ingestion:** Replace or hash `user_id` with a keyed HMAC/salt stored in Secret Manager before writing to Silver or Gold, and keep raw identifiers out of Parquet/analytics marts.
  2. **Access control & retention:** Restrict Bronze raw buckets and MongoDB collections to engineering roles only, enforce retention/deletion policies for raw records, and verify that low-count station/hour cells cannot re-identify an individual rider.
  3. **Auditability:** Keep no PII in logs, notebooks, or `ops.*` tables.

---

## Data Licences & Citations

- **BIXI Montréal Open Data:** Published under **CC BY 4.0** via BIXI Montréal / Ville de Montréal open-data portal (`https://bixi.com/en/open-data/`).
- **Open-Meteo Historical Weather API:** Published under **CC BY 4.0** (`https://archive-api.open-meteo.com/v1/archive`).

---

## Contribution & AI-Use Statement

| Member | Student ID | Role / Contribution |
|---|---|---|
| Cennet Yelbay | 2081836 | Solo — Cloud setup (Atlas, Neon), real-data fixes & memory streaming, testing, notebook walkthrough,
**AI assistance:** An AI coding assistant was used for debugging environment/driver issues (`certifi` TLS for Atlas, `psycopg3` type alignment, low-memory chunking for 30.6M rows) and drafting documentation . 
