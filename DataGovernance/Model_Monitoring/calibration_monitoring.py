"""
37. Calibration Monitoring: Expected vs Actual Bad Rate + Vintage Curves
==========================================================================
Azure Data Engineering Product | PySpark + pandas

Part of the Model Monitoring Program (with psi_monitoring,
roc_auc_monitoring, distribution_charts, score_stability_monitoring,
data_quality_monitoring, segment_monitoring, monitoring_report).

PURPOSE
-------
AUC tells you the model still RANKS risk. Calibration tells you the
scores still MEAN what they claim. This module checks, per score band
and production period:

  * Expected bad rate - the bad rate each band showed on the baseline
    (the rate the business priced / decisioned against).
  * Actual bad rate   - what the band is really producing now.
  * Ratio actual / expected per band and overall. A band is GREEN when
    its ratio sits inside [0.80, 1.25], AMBER inside [0.67, 1.50],
    RED outside (defaults, configurable). Persistent ratios above 1
    mean the model UNDER-predicts risk (losses arrive unpriced); below
    1 it OVER-predicts (good business is being declined for nothing).

It also builds the VINTAGE table - bad rate by application month x
months-on-book (MOB) - so deterioration is visible cohort by cohort
before it fully matures, using the same MOB derivation discipline as
roc_auc_monitoring (a bad month counts only when fully observed).

NOTE on direction: bands are built on score quantiles of the baseline.
Set higher_is_riskier correctly for your score - for a fraud score,
higher = riskier; for a bureau-style score, lower = riskier.

Run: spark-submit calibration_monitoring.py
Demo: DEMO_MODE=1 spark-submit calibration_monitoring.py
"""

import json
import os
from typing import Any, Dict, List, Optional

import numpy as np
import pandas as pd

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.functions import col, when

CONFIG = {
    "baseline_source": json.loads(os.environ.get(
        "MM_BASELINE_SOURCE_JSON",
        '{"type": "delta", "path": "/mnt/risk/monitoring/baseline"}')),
    "production_source": json.loads(os.environ.get(
        "MM_PRODUCTION_SOURCE_JSON",
        '{"type": "delta", "path": "/mnt/risk/monitoring/production"}')),
    "score_fields": json.loads(os.environ.get(
        "MM_SCORE_FIELDS_JSON", '["fraud_score"]')),
    "target_column": os.environ.get("MM_TARGET", "is_bad"),
    "application_date_column": os.environ.get("MM_DATE_COLUMN",
                                              "application_date"),
    "first_bad_date_column": os.environ.get("MM_FIRST_BAD_COLUMN",
                                            "first_bad_date"),
    "higher_is_riskier": True,
    "num_bands": 10,
    "max_mob": 12,
    "ratio_green": (0.80, 1.25),
    "ratio_amber": (0.67, 1.50),
    "min_band_n": 200,          # bands thinner than this are not judged
    "seed": 42,
}


def get_spark(app_name: str = "calibration-monitoring") -> SparkSession:
    """Create (or reuse) a Hive-enabled Spark session."""
    try:
        active = SparkSession.getActiveSession()
        if active is not None:
            return active
    except Exception:
        pass
    return (SparkSession.builder.appName(app_name)
            .enableHiveSupport()
            .getOrCreate())


def read_source(spark: SparkSession, source: Dict[str, Any],
                label: str) -> DataFrame:
    """Read one source dict (hive / jdbc / delta / parquet / csv / json).

    Credentials come from the environment - never hardcoded.
    """
    stype = source["type"].lower()
    if stype == "hive":
        df = spark.table(source["table"])
    elif stype == "jdbc":
        df = (spark.read.format("jdbc")
              .option("url", os.environ["JDBC_URL"])
              .option("dbtable", source["table"])
              .option("user", os.environ.get("JDBC_USER", ""))
              .option("password", os.environ.get("JDBC_PASSWORD", ""))
              .options(**source.get("options", {}))
              .load())
    elif stype in ("delta", "parquet", "csv", "json"):
        df = spark.read.format(stype).options(
            **source.get("options", {})).load(source["path"])
    else:
        raise ValueError(f"unsupported source type: {stype}")
    if source.get("filter"):
        df = df.filter(source["filter"])
    print(f"[load] {label}: {df.count()} rows ({stype})")
    return df


# ===========================================================================
# PURE CORES (pandas)
# ===========================================================================
def ratio_status(ratio: float, green: tuple = (0.80, 1.25),
                 amber: tuple = (0.67, 1.50)) -> str:
    """RAG status for an actual/expected ratio."""
    if green[0] <= ratio <= green[1]:
        return "GREEN"
    if amber[0] <= ratio <= amber[1]:
        return "AMBER"
    return "RED"


def baseline_band_profile(baseline: pd.DataFrame, score_col: str,
                          label_col: str, num_bands: int = 10,
                          higher_is_riskier: bool = True) -> Dict[str, Any]:
    """PURE: score-band edges + expected bad rate per band, from baseline.

    Band 1 is always the RISKIEST band (top scores when higher is
    riskier, bottom scores otherwise) so band numbering is comparable
    across modules and periods.
    """
    df = baseline[[score_col, label_col]].dropna()
    if len(df) == 0:
        raise ValueError("baseline is empty after dropping null scores")
    edges = np.unique(np.quantile(
        df[score_col].astype(float),
        [i / num_bands for i in range(1, num_bands)]))
    idx = np.searchsorted(edges, df[score_col].astype(float).to_numpy(),
                          side="right")
    # quantile band 0 = lowest scores; flip when higher scores are riskier
    band = (len(edges) + 1 - idx) if higher_is_riskier else (idx + 1)
    work = df.assign(band=band)
    expected = {}
    for b, grp in work.groupby("band"):
        expected[int(b)] = float(grp[label_col].mean())
    return {"edges": [float(e) for e in edges], "expected": expected}


def calibration_table(current: pd.DataFrame, score_col: str,
                      label_col: str, edges: List[float],
                      expected: Dict[int, float],
                      higher_is_riskier: bool = True,
                      green: tuple = (0.80, 1.25),
                      amber: tuple = (0.67, 1.50),
                      min_band_n: int = 200) -> Dict[str, Any]:
    """PURE: expected vs actual bad rate per band for one period.

    Returns per-band rows (n, expected, actual, ratio, status), the
    population-weighted overall ratio, and the worst judged band.
    Bands below min_band_n are reported but not status-judged - a
    ratio on 30 accounts is noise, not miscalibration.
    """
    df = current[[score_col, label_col]].dropna()
    if len(df) == 0:
        raise ValueError("current period is empty after dropping nulls")
    idx = np.searchsorted(np.array(edges),
                          df[score_col].astype(float).to_numpy(),
                          side="right")
    band = (len(edges) + 1 - idx) if higher_is_riskier else (idx + 1)
    work = df.assign(band=band)
    rows, exp_bad_total, act_bad_total, worst = [], 0.0, 0.0, "GREEN"
    rank = {"GREEN": 0, "AMBER": 1, "RED": 2}
    for b in sorted(expected):
        grp = work[work["band"] == b]
        n = len(grp)
        exp_rate = expected[b]
        act_rate = float(grp[label_col].mean()) if n else 0.0
        ratio = (act_rate / exp_rate) if exp_rate > 0 else (
            1.0 if act_rate == 0 else float("inf"))
        judged = n >= min_band_n and exp_rate > 0
        status = ratio_status(ratio, green, amber) if judged else "NOT_JUDGED"
        if judged and rank[status] > rank[worst]:
            worst = status
        exp_bad_total += exp_rate * n
        act_bad_total += act_rate * n
        rows.append({"band": int(b), "n": int(n),
                     "expected_bad_rate": exp_rate,
                     "actual_bad_rate": act_rate,
                     "ratio": ratio, "status": status})
    overall_ratio = (act_bad_total / exp_bad_total
                     if exp_bad_total > 0 else 1.0)
    return {"bands": rows, "overall_ratio": float(overall_ratio),
            "overall_status": ratio_status(overall_ratio, green, amber),
            "worst_band_status": worst}


def vintage_table(mob_frame: pd.DataFrame, max_mob: int) -> List[Dict[str, Any]]:
    """PURE: bad rate by cohort month x MOB from a derived MOB frame.

    Input: pandas frame with 'month' plus binary columns mob_0..mob_K
    (1 = went bad within that many months on book), as produced by
    derive_mob_targets(). Output: one row per cohort month with the
    cumulative bad rate at each MOB (None where the cohort has not
    matured to that MOB - never a misleading 0).
    """
    out = []
    for month, grp in mob_frame.groupby("month"):
        row: Dict[str, Any] = {"month": str(month), "n": int(len(grp))}
        for k in range(max_mob + 1):
            c = f"mob_{k}"
            if c in grp.columns and grp[c].notna().any():
                row[c] = float(grp[c].mean())
            else:
                row[c] = None
        out.append(row)
    return sorted(out, key=lambda r: r["month"])


# ===========================================================================
# SPARK SIDE - MOB DERIVATION (same discipline as roc_auc_monitoring)
# ===========================================================================
def derive_mob_targets(df: DataFrame, application_date_column: str,
                       first_bad_date_column: str, max_mob: int,
                       as_of_date: Optional[str] = None) -> DataFrame:
    """Derive cumulative MOB bad flags mob_0..mob_max in Spark.

    mob = ceil(months between application and first bad). A mob_k flag
    is only set (0/1) when the account has been observable for the full
    k+1 months; otherwise it stays null so immature cohorts never drag
    a vintage rate toward zero.
    """
    as_of = F.lit(as_of_date) if as_of_date else F.current_date()
    months_on_book = F.ceil(
        F.datediff(col(first_bad_date_column),
                   col(application_date_column)) / (365.25 / 12))
    observable = F.datediff(as_of, col(application_date_column)) / (365.25 / 12)
    out = df.withColumn("_mob", months_on_book)
    for k in range(max_mob + 1):
        out = out.withColumn(
            f"mob_{k}",
            when(observable < (k + 1), None)
            .when(col(first_bad_date_column).isNull(), 0)
            .when(col("_mob") <= k, 1)
            .otherwise(0))
    return out.drop("_mob")


def run_calibration(
    spark: SparkSession, baseline_source: Dict[str, Any],
    production_source: Dict[str, Any], score_fields: List[str],
    target_column: str, application_date_column: str,
    first_bad_date_column: str, higher_is_riskier: bool = True,
    num_bands: int = 10, max_mob: int = 12,
    ratio_green: tuple = (0.80, 1.25), ratio_amber: tuple = (0.67, 1.50),
    min_band_n: int = 200,
) -> Dict[str, Any]:
    """Calibration per score x production month + vintage per score.

    The primary score also gets the vintage table (built from the
    production frame's dates). Returns detail rows, latest statuses,
    vintage rows and alerts.
    """
    baseline = read_source(spark, baseline_source, "baseline")
    production = read_source(spark, production_source, "production")
    prod = production.withColumn(
        "_period", F.date_format(col(application_date_column), "yyyy-MM"))
    periods = [r["_period"] for r in
               prod.select("_period").distinct().orderBy("_period")
               .collect()]
    base_pdf = baseline.select(*score_fields, target_column).toPandas()

    detail, alerts, latest_status = [], [], {}
    for score in score_fields:
        profile = baseline_band_profile(base_pdf, score, target_column,
                                        num_bands, higher_is_riskier)
        for period in periods:
            cur = prod.filter(col("_period") == period) \
                      .select(score, target_column).toPandas()
            res = calibration_table(cur, score, target_column,
                                    profile["edges"], profile["expected"],
                                    higher_is_riskier, ratio_green,
                                    ratio_amber, min_band_n)
            detail.append({"score": score, "period": period,
                           "overall_ratio": res["overall_ratio"],
                           "overall_status": res["overall_status"],
                           "worst_band_status": res["worst_band_status"],
                           "bands": res["bands"]})
            latest_status[score] = res["worst_band_status"]
            if res["worst_band_status"] != "GREEN":
                bad = [b for b in res["bands"]
                       if b["status"] in ("AMBER", "RED")]
                alerts.append(
                    f"{score} {period}: calibration "
                    f"{res['worst_band_status']} - bands "
                    f"{[b['band'] for b in bad]} off expected "
                    f"(overall ratio {res['overall_ratio']:.2f})")

    vintage: List[Dict[str, Any]] = []
    if score_fields:
        derived = derive_mob_targets(production, application_date_column,
                                     first_bad_date_column, max_mob)
        mob_pdf = derived.withColumn(
            "month", F.date_format(col(application_date_column), "yyyy-MM")
        ).select("month", *[f"mob_{k}" for k in range(max_mob + 1)]) \
         .toPandas()
        vintage = vintage_table(mob_pdf, max_mob)

    statuses = list(latest_status.values())
    overall = ("RED" if "RED" in statuses else
               "AMBER" if "AMBER" in statuses else "GREEN")
    print(f"[calibration] overall {overall}; {len(alerts)} alerts; "
          f"vintage cohorts: {len(vintage)}")
    return {"detail": detail, "latest_status": latest_status,
            "status": overall, "alerts": alerts, "vintage": vintage}


# ===========================================================================
# DEMO + MAIN
# ===========================================================================
def make_demo_frames(spark: SparkSession, seed: int = 42):
    """Synthetic baseline + production where high bands miscalibrate.

    Production keeps the same ranking but the actual bad rate in the
    mid-to-high score range inflates ~1.8x over baseline - calibration
    should flag those bands even though AUC barely moves. (The very
    top band's expected rate is already ~0.8, so its ratio is
    mathematically capped near 1.25 - ratio-based calibration bites
    hardest in the middle bands, which is realistic.)
    """
    rng = np.random.default_rng(seed)

    def _frame(n, date, inflate_top=False):
        score = rng.normal(500, 120, n)
        p_bad = 1 / (1 + np.exp(-(score - 620) / 55))
        if inflate_top:
            mid_high = (score >= 540) & (score <= 660)
            p_bad = np.where(mid_high, np.minimum(p_bad * 1.8, 0.95),
                             p_bad)
        bad = (rng.random(n) < p_bad).astype(int)
        app = pd.to_datetime(date)
        first_bad = app + pd.to_timedelta(
            np.where(bad == 1, rng.integers(30, 300, n), 0), unit="D")
        return pd.DataFrame({
            "application_date": app, "fraud_score": score.round(1),
            "is_bad": bad,
            "first_bad_date": np.where(bad == 1, first_bad, pd.NaT)})

    base = _frame(30_000, "2025-03-15")
    prod = pd.concat([_frame(10_000, "2025-08-15", inflate_top=True),
                      _frame(10_000, "2025-09-15", inflate_top=True)],
                     ignore_index=True)
    sdf = spark.createDataFrame(pd.concat([base, prod], ignore_index=True))
    return (sdf.filter(col("application_date") < "2025-07-01"),
            sdf.filter(col("application_date") >= "2025-07-01"))


def main() -> None:
    spark = get_spark()
    cfg = CONFIG
    if os.environ.get("DEMO_MODE") == "1":
        print("[main] DEMO_MODE - synthetic miscalibration baked in")
        baseline, production = make_demo_frames(spark, cfg["seed"])
        base_pdf = baseline.select(*cfg["score_fields"],
                                   cfg["target_column"]).toPandas()
        prod = production.withColumn(
            "_period", F.date_format(col(cfg["application_date_column"]),
                                     "yyyy-MM"))
        for score in cfg["score_fields"]:
            profile = baseline_band_profile(
                base_pdf, score, cfg["target_column"], cfg["num_bands"],
                cfg["higher_is_riskier"])
            for period in ["2025-08", "2025-09"]:
                cur = prod.filter(col("_period") == period) \
                          .select(score, cfg["target_column"]).toPandas()
                res = calibration_table(
                    cur, score, cfg["target_column"], profile["edges"],
                    profile["expected"], cfg["higher_is_riskier"],
                    tuple(cfg["ratio_green"]), tuple(cfg["ratio_amber"]),
                    cfg["min_band_n"])
                print(f"  {score} {period}: overall ratio "
                      f"{res['overall_ratio']:.2f} "
                      f"({res['overall_status']}), worst band "
                      f"{res['worst_band_status']}")
    else:
        result = run_calibration(
            spark, cfg["baseline_source"], cfg["production_source"],
            score_fields=cfg["score_fields"],
            target_column=cfg["target_column"],
            application_date_column=cfg["application_date_column"],
            first_bad_date_column=cfg["first_bad_date_column"],
            higher_is_riskier=cfg["higher_is_riskier"],
            num_bands=cfg["num_bands"], max_mob=cfg["max_mob"],
            ratio_green=tuple(cfg["ratio_green"]),
            ratio_amber=tuple(cfg["ratio_amber"]),
            min_band_n=cfg["min_band_n"])
        for a in result["alerts"]:
            print(f"  ALERT: {a}")
    spark.stop()


if __name__ == "__main__":
    main()
