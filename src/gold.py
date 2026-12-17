"""
gold.py — silver → gold marts in PostgreSQL (Neon) or SQLite fallback.

Marts (one row per …):
  gold.daily_rides      date            rides, median/mean duration, member share (NULL when the era has no flag),
                                        weather of the day (mean temp, total precip), weekday flag
  gold.hourly_profile   season × hour   share of rides starting at that hour
  gold.station_day      station × date  departures, arrivals (keyed by code: or name: key)
  gold.weather_daily    date            mean/min/max temp, precipitation, rainy-day flag
  ops.schema_registry   file            era, columns, rows in/out (from the manifest)
  ops.dq_results        run × file      cleaning log + warnings
  ops.pipeline_runs     step            status log

Loading is idempotent: every load deletes the partition (season/month) it is about to write.
"""
from __future__ import annotations

import json

import pandas as pd
from sqlalchemy import BigInteger, Boolean, DateTime, Float, Integer, Text, text

from . import config
from .silver import iter_silver_ride_partitions, read_silver_weather
from .storage import gold_engine, qualify, bronze_db
from . import storage
from .bronze import log_run


def _delete_insert(df: pd.DataFrame, table: str, key_cols: list[str]) -> int:
    """Delete rows whose key values appear in df, then append df. Works on Postgres and SQLite."""
    eng = gold_engine(); t = qualify(table)
    if df.empty:
        return 0
    with eng.begin() as con:
        try:
            keys = df[key_cols].drop_duplicates()
            for _, row in keys.iterrows():
                cond = " AND ".join(f"{c} = :{c}" for c in key_cols)
                con.execute(text(f"DELETE FROM {t} WHERE {cond}"), {c: (row[c].item() if hasattr(row[c], 'item') else row[c]) for c in key_cols})
        except Exception:  # table may not exist yet on SQLite
            pass
    df.to_sql(t.split(".")[-1], eng, schema=(None if "." not in t else t.split(".")[0]), if_exists="append", index=False, method="multi", chunksize=5000)
    return len(df)


def build_daily_rides(rides: pd.DataFrame, weather: pd.DataFrame) -> pd.DataFrame:
    r = rides.copy(); r["date"] = r["start_ts"].dt.tz_convert(config.TZ).dt.date
    g = r.groupby("date").agg(rides=("ride_id", "count"), mean_duration_min=("duration_sec", lambda s: s.mean() / 60),
                              median_duration_min=("duration_sec", lambda s: s.median() / 60),
                              member_share=("is_member", "mean"), schema_era=("schema_era", "first")).reset_index()
    g["date"] = pd.to_datetime(g["date"]); g["season"] = g["date"].dt.year; g["month"] = g["date"].dt.month
    g["is_weekend"] = g["date"].dt.weekday >= 5
    if not weather.empty:
        w = weather.copy(); w["date"] = w["ts"].dt.tz_convert(config.TZ).dt.normalize().dt.tz_localize(None)
        wd = w.groupby("date").agg(temp_mean_c=("temp_c", "mean"), temp_max_c=("temp_c", "max"), precip_mm=("precip_mm", "sum")).reset_index()
        g = g.merge(wd, on="date", how="left")
    else:
        g["temp_mean_c"] = g["temp_max_c"] = g["precip_mm"] = None
    return g[["date", "season", "month", "is_weekend", "rides", "mean_duration_min", "median_duration_min", "member_share", "temp_mean_c", "temp_max_c", "precip_mm", "schema_era"]]


def build_hourly_profile(rides: pd.DataFrame) -> pd.DataFrame:
    r = rides.copy(); r["hour"] = r["start_ts"].dt.tz_convert(config.TZ).dt.hour; r["season"] = r["season"].astype(int)
    g = r.groupby(["season", "hour"]).size().rename("rides").reset_index()
    g["share"] = g["rides"] / g.groupby("season")["rides"].transform("sum")
    return g


def build_station_day(rides: pd.DataFrame) -> pd.DataFrame:
    r = rides.copy(); r["date"] = pd.to_datetime(r["start_ts"].dt.tz_convert(config.TZ).dt.date)
    dep = r.groupby(["date", "start_station_key"]).size().rename("departures").reset_index().rename(columns={"start_station_key": "station_key"})
    arr = r.dropna(subset=["end_station_key"]).groupby(["date", "end_station_key"]).size().rename("arrivals").reset_index().rename(columns={"end_station_key": "station_key"})
    g = dep.merge(arr, on=["date", "station_key"], how="outer").fillna({"departures": 0, "arrivals": 0})
    g["season"] = g["date"].dt.year; g["month"] = g["date"].dt.month
    return g[["date", "season", "month", "station_key", "departures", "arrivals"]]


def build_weather_daily(weather: pd.DataFrame) -> pd.DataFrame:
    if weather.empty:
        return pd.DataFrame()
    w = weather.copy(); w["date"] = w["ts"].dt.tz_convert(config.TZ).dt.normalize().dt.tz_localize(None)
    g = w.groupby("date").agg(temp_mean_c=("temp_c", "mean"), temp_min_c=("temp_c", "min"), temp_max_c=("temp_c", "max"),
                              precip_mm=("precip_mm", "sum"), snow_cm=("snow_cm", "sum"), wind_max_kmh=("wind_kmh", "max"),
                              hours_observed=("temp_c", "count")).reset_index()
    g["rainy_day"] = g["precip_mm"] >= 1.0; g["season"] = g["date"].dt.year; g["month"] = g["date"].dt.month
    return g


SCHEMA_REGISTRY_COLS = [
    "file_name", "path", "kind", "sha256", "size_bytes", "columns", "schema_era",
    "registered_at", "processed", "rows_in", "rows_out", "processed_at",
    "season", "url", "members", "fetched_at", "source_doc_id", "loaded_at",
]
DQ_RESULTS_COLS = [
    "stage", "file", "schema_era", "rows_in", "rows_out", "cleaning_log", "warnings",
    "partitions", "year", "month", "partition", "seasons",
    "cross_file_duplicates_dropped", "note", "source_doc_id", "loaded_at",
]
PIPELINE_RUNS_COLS = ["source_doc_id", "step", "status", "at", "detail", "loaded_at"]


OPS_DTYPES = {
    "ops.schema_registry": {
        "file_name": Text(), "path": Text(), "kind": Text(), "sha256": Text(),
        "size_bytes": BigInteger(), "columns": Text(), "schema_era": Text(),
        "registered_at": Text(), "processed": Boolean(), "rows_in": Float(),
        "rows_out": Float(), "processed_at": Text(), "season": Integer(),
        "url": Text(), "members": Text(), "fetched_at": Text(),
        "source_doc_id": Text(), "loaded_at": DateTime(timezone=True),
    },
    "ops.dq_results": {
        "stage": Text(), "file": Text(), "schema_era": Text(), "rows_in": Float(),
        "rows_out": Float(), "cleaning_log": Text(), "warnings": Text(),
        "partitions": Text(), "year": Float(), "month": Float(), "partition": Text(),
        "seasons": Text(), "cross_file_duplicates_dropped": Float(),
        "note": Text(), "source_doc_id": Text(), "loaded_at": DateTime(timezone=True),
    },
    "ops.pipeline_runs": {
        "source_doc_id": Text(), "step": Text(), "status": Text(),
        "at": DateTime(timezone=True), "detail": Text(), "loaded_at": DateTime(timezone=True),
    },
}


def _align_cols(df: pd.DataFrame, cols: list[str]) -> pd.DataFrame:
    """Keep a fixed column set and serialize nested lists/dicts for SQL storage."""
    out = df.copy()
    if "_id" in out.columns:
        out["source_doc_id"] = out["_id"].astype(str)
    out["loaded_at"] = pd.Timestamp.now(tz="UTC")
    for c in cols:
        if c not in out.columns:
            out[c] = None
    out = out[cols]
    for c in cols:
        if out[c].map(lambda v: isinstance(v, (list, dict))).any():
            out[c] = out[c].map(lambda v: json.dumps(v, default=str) if isinstance(v, (list, dict)) else None)
    return out


def _replace_table(df: pd.DataFrame, table: str, dtype: dict | None = None) -> int:
    """Replace an ops snapshot table atomically inside one transaction."""
    if df.empty:
        return 0
    eng = gold_engine(); t = qualify(table)
    schema_name = t.split(".")[0] if "." in t else None
    tbl_name = t.split(".")[-1]
    with eng.begin() as con:
        try:
            con.execute(text(f"DELETE FROM {t}"))
        except Exception:
            pass
    df.to_sql(tbl_name, eng, schema=schema_name, if_exists="append", index=False, method="multi", chunksize=2000, dtype=dtype)
    return len(df)


def build_weather_hourly_from_mongo() -> pd.DataFrame:
    """Flatten MongoDB weather_raw documents into typed hourly rows with source_doc_id provenance."""
    docs = list(bronze_db()["weather_raw"].find({}))
    frames = []
    now_utc = pd.Timestamp.now(tz="UTC")
    for doc in docs:
        h = doc.get("payload", {}).get("hourly", {})
        times = h.get("time", [])
        if not times:
            continue
        if any(len(arr) != len(times) for arr in h.values()):
            raise ValueError(f"weather_raw doc {doc.get('_id')} has misaligned parallel arrays")
        part = pd.DataFrame({
            "ts": pd.to_datetime(times),
            "temp_c": h.get("temperature_2m"),
            "precip_mm": h.get("precipitation"),
            "rain_mm": h.get("rain"),
            "snow_cm": h.get("snowfall"),
            "wind_kmh": h.get("wind_speed_10m"),
            "humidity_pct": h.get("relative_humidity_2m"),
        })
        part["ts"] = part["ts"].dt.tz_localize(config.TZ, ambiguous="NaT", nonexistent="shift_forward")
        part = part[part["ts"].notna()].drop_duplicates("ts")
        part["source_doc_id"] = str(doc.get("_id", ""))
        part["loaded_at"] = now_utc
        frames.append(part)
    if not frames:
        return pd.DataFrame()
    df = pd.concat(frames, ignore_index=True).drop_duplicates("ts", keep="last")
    for c in ["temp_c", "precip_mm", "rain_mm", "snow_cm", "wind_kmh", "humidity_pct"]:
        df[c] = pd.to_numeric(df[c], errors="coerce")
    return df[["ts", "temp_c", "precip_mm", "rain_mm", "snow_cm", "wind_kmh", "humidity_pct", "source_doc_id", "loaded_at"]]


def load_gold(seasons: list[int] | None = None) -> dict:
    partitions = iter_silver_ride_partitions(seasons)
    if not partitions:
        raise RuntimeError("no silver rides to load")
    weather = read_silver_weather()
    needed = ["ride_id", "season", "month", "start_ts", "duration_sec", "start_station_key", "end_station_key", "is_member", "schema_era"]
    daily_parts, hp_parts, sd_parts = [], [], []
    # Aggregate one (season, month) partition at a time so 10M+ row seasons fit comfortably in 8 GB RAM
    for part_files in partitions:
        df_m = pd.concat([pd.read_parquet(f, columns=needed) for f in part_files], ignore_index=True)
        if len(part_files) > 1:
            n_dup = int(df_m.duplicated("ride_id").sum())
            if n_dup:
                bronze_db()["dq_results"].insert_one({
                    "stage": "silver_read", "seasons": seasons, "cross_file_duplicates_dropped": n_dup,
                    "note": "same ride_id in two source files (overlapping extracts)",
                })
            df_m = df_m.drop_duplicates("ride_id")
        daily_parts.append(build_daily_rides(df_m, weather))
        r_hp = df_m[["season"]].copy()
        r_hp["hour"] = df_m["start_ts"].dt.tz_convert(config.TZ).dt.hour
        r_hp["season"] = r_hp["season"].astype(int)
        hp_parts.append(r_hp.groupby(["season", "hour"]).size().rename("rides").reset_index())
        sd_parts.append(build_station_day(df_m))

    counts = {}
    daily = pd.concat(daily_parts, ignore_index=True)
    counts["gold.daily_rides"] = _delete_insert(daily, "gold.daily_rides", ["season", "month"])

    hp = pd.concat(hp_parts, ignore_index=True).groupby(["season", "hour"], as_index=False)["rides"].sum()
    hp["share"] = hp["rides"] / hp.groupby("season")["rides"].transform("sum")
    counts["gold.hourly_profile"] = _delete_insert(hp, "gold.hourly_profile", ["season"])

    sd = pd.concat(sd_parts, ignore_index=True)
    counts["gold.station_day"] = _delete_insert(sd, "gold.station_day", ["season", "month"])

    wd = build_weather_daily(weather)
    if not wd.empty:
        counts["gold.weather_daily"] = _delete_insert(wd, "gold.weather_daily", ["season", "month"])
    wh = build_weather_hourly_from_mongo()
    if not wh.empty:
        counts["gold.weather_hourly"] = _replace_table(wh, "gold.weather_hourly")

    # ops tables projected from the MongoDB bronze store
    man_docs = list(bronze_db()["file_manifest"].find({}))
    if man_docs:
        counts["ops.schema_registry"] = _replace_table(_align_cols(pd.DataFrame(man_docs), SCHEMA_REGISTRY_COLS), "ops.schema_registry", dtype=OPS_DTYPES["ops.schema_registry"])
    dq_docs = list(bronze_db()["dq_results"].find({}))
    if dq_docs:
        counts["ops.dq_results"] = _replace_table(_align_cols(pd.DataFrame(dq_docs), DQ_RESULTS_COLS), "ops.dq_results", dtype=OPS_DTYPES["ops.dq_results"])
    run_docs = list(bronze_db()["pipeline_runs"].find({}))
    if run_docs:
        norm_runs = []
        for r in run_docs:
            extra = {k: v for k, v in r.items() if k not in ("_id", "step", "status", "at")}
            norm_runs.append({
                "source_doc_id": str(r.get("_id", "")),
                "step": r.get("step"),
                "status": r.get("status"),
                "at": pd.to_datetime(r.get("at"), utc=True, errors="coerce"),
                "detail": json.dumps(extra, default=str),
            })
        counts["ops.pipeline_runs"] = _replace_table(_align_cols(pd.DataFrame(norm_runs), PIPELINE_RUNS_COLS), "ops.pipeline_runs", dtype=OPS_DTYPES["ops.pipeline_runs"])
    log_run("gold.load", "ok", **counts)
    return counts
