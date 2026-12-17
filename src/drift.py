"""
drift.py — drift as a data-quality problem.

Three kinds, all written to ops.drift_report:
  schema drift        columns of each source file vs the registered eras (from the manifest)
  KPI continuity      a metric that stops being computable (member_share after 2021)
  distribution drift  PSI and KS between a reference season and a current season for
                      duration, hour-of-day, start-station mix, daily volume
Thresholds: PSI < 0.10 stable · 0.10–0.25 moderate · > 0.25 major.  KS p < 0.01 flags a shift
(with large n almost everything is "significant" — PSI carries the decision, KS is informative).
"""
from __future__ import annotations

from datetime import datetime, timezone

import numpy as np
import pandas as pd
from scipy import stats

from . import config
from .silver import iter_silver_ride_partitions
from .storage import gold_engine, qualify, bronze_db
from . import storage
from .bronze import log_run


def psi(ref: np.ndarray, cur: np.ndarray, bins: int | np.ndarray = 10) -> float:
    if isinstance(bins, int):
        edges = np.unique(np.quantile(ref, np.linspace(0, 1, bins + 1)))
    else:
        edges = bins
    r = np.histogram(ref, edges)[0] / len(ref); c = np.histogram(cur, edges)[0] / len(cur)
    r = np.clip(r, 1e-6, None); c = np.clip(c, 1e-6, None)
    return float(np.sum((c - r) * np.log(c / r)))


def psi_categorical(ref: pd.Series, cur: pd.Series, top: int = 50) -> float:
    cats = ref.value_counts().head(top).index
    r = ref.value_counts(normalize=True).reindex(cats).fillna(0).values; c = cur.value_counts(normalize=True).reindex(cats).fillna(0).values
    r = np.clip(r, 1e-6, None); c = np.clip(c, 1e-6, None)
    return float(np.sum((c - r) * np.log(c / r)))


def level(p: float) -> str:
    return "stable" if p < 0.10 else "moderate" if p < 0.25 else "major"


def _load_season_drift_slice(season: int, sample: int) -> tuple[pd.DataFrame, pd.Series]:
    """Stream one season month-by-month to collect full daily volume and a bounded sample."""
    partitions = iter_silver_ride_partitions([season])
    if not partitions:
        return pd.DataFrame(), pd.Series(dtype="int64")
    cols = ["ride_id", "season", "schema_era", "is_member", "start_lat", "duration_sec", "start_ts", "start_station_key"]
    per_part = max(1, (sample // len(partitions)) + 5_000)
    vol_parts, sample_parts = [], []
    for pfiles in partitions:
        df_m = pd.concat([pd.read_parquet(f, columns=cols) for f in pfiles], ignore_index=True)
        if len(pfiles) > 1:
            df_m = df_m.drop_duplicates("ride_id")
        dates = df_m["start_ts"].dt.tz_convert(config.TZ).dt.date
        vol_parts.append(df_m.groupby(dates).size())
        take = min(len(df_m), per_part)
        sample_parts.append(df_m.sample(take, random_state=0) if len(df_m) > take else df_m)
    vol = pd.concat(vol_parts).groupby(level=0).sum()
    samp = pd.concat(sample_parts, ignore_index=True)
    if len(samp) > sample:
        samp = samp.sample(sample, random_state=0)
    return samp, vol


def drift_report(ref_season: int, cur_season: int, sample: int = 200_000) -> pd.DataFrame:
    ref, vol_ref = _load_season_drift_slice(ref_season, sample)
    cur, vol_cur = _load_season_drift_slice(cur_season, sample)
    if ref.empty or cur.empty:
        raise RuntimeError(f"need silver data for both seasons {ref_season} and {cur_season}")
    rows = []
    now = datetime.now(timezone.utc).isoformat()

    def add(metric, kind, value, detail, flag):
        rows.append({"ref_season": ref_season, "cur_season": cur_season, "metric": metric, "kind": kind, "value": float(value) if value is not None else None,
                     "detail": detail, "flag": flag, "computed_at": now})

    # schema drift: eras present per season
    eras_ref, eras_cur = sorted(ref["schema_era"].unique()), sorted(cur["schema_era"].unique())
    add("schema_era", "schema", None, f"{eras_ref} -> {eras_cur}", "changed" if eras_ref != eras_cur else "same")
    # KPI continuity
    for col in ["is_member", "start_lat", "duration_sec"]:
        nr, nc = ref[col].notna().mean(), cur[col].notna().mean()
        add(f"{col}_availability", "kpi_continuity", nc - nr, f"non-null share {nr:.2f} -> {nc:.2f}", "broken" if nr > 0.5 > nc or nc > 0.5 > nr else "ok")
    # distribution drift
    d_ref = ref["duration_sec"].dropna().values; d_cur = cur["duration_sec"].dropna().values
    p = psi(d_ref, d_cur); ks = stats.ks_2samp(d_ref, d_cur)
    add("duration_sec", "psi", p, f"median {np.median(d_ref)/60:.1f} -> {np.median(d_cur)/60:.1f} min; KS p={ks.pvalue:.2g}", level(p))
    h_ref = ref["start_ts"].dt.tz_convert(config.TZ).dt.hour.values; h_cur = cur["start_ts"].dt.tz_convert(config.TZ).dt.hour.values
    p = psi(h_ref, h_cur, np.arange(0, 25)); add("hour_of_day", "psi", p, f"peak hour {np.bincount(h_ref).argmax()} -> {np.bincount(h_cur).argmax()}", level(p))
    p = psi_categorical(ref["start_station_key"], cur["start_station_key"])
    add("start_station_mix", "psi", p, f"stations {ref['start_station_key'].nunique()} -> {cur['start_station_key'].nunique()} (keys differ across eras: codes vs names)", level(p))
    wr = ref["start_ts"].dt.tz_convert(config.TZ).dt.weekday.values; wc = cur["start_ts"].dt.tz_convert(config.TZ).dt.weekday.values
    p = psi(wr, wc, np.arange(0, 8)); add("weekday", "psi", p, f"weekend share {np.mean(wr>=5):.2f} -> {np.mean(wc>=5):.2f}", level(p))
    add("daily_volume", "level", vol_cur.mean() / max(vol_ref.mean(), 1) - 1, f"mean rides/day {vol_ref.mean():.0f} -> {vol_cur.mean():.0f}", "growth" if vol_cur.mean() > vol_ref.mean() else "decline")

    rep = pd.DataFrame(rows)
    eng = gold_engine(); t = qualify("ops.drift_report")
    from sqlalchemy import text
    with eng.begin() as con:
        try: con.execute(text(f"DELETE FROM {t} WHERE ref_season = :r AND cur_season = :c"), {"r": ref_season, "c": cur_season})
        except Exception: pass
    (rep.to_sql("drift_report", eng, schema="ops", if_exists="append", index=False) if not storage.IS_SQLITE else rep.to_sql("ops_drift_report", eng, if_exists="append", index=False))
    bronze_db()["drift_reports"].insert_one({"ref_season": ref_season, "cur_season": cur_season, "rows": rep.to_dict("records"), "at": now})
    log_run("drift", "warning" if (rep["flag"].isin(["major", "broken", "changed"])).any() else "ok", ref=ref_season, cur=cur_season)
    return rep
