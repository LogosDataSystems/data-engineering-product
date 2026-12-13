"""
39. Segment Monitoring: Performance Where the Average Hides Problems
=====================================================================
Azure Data Engineering Product | PySpark + pandas + scikit-learn

Part of the Model Monitoring Program (with psi_monitoring,
roc_auc_monitoring, distribution_charts, score_stability_monitoring,
calibration_monitoring, data_quality_monitoring, monitoring_report).

PURPOSE
-------
An overall AUC of 0.85 can hide a segment where the model has quietly
fallen to 0.60. This module computes, per segment value (channel,
product, geography - the segment field is an argument) and period:

  * volume and bad rate (and the segment's bad-rate ratio vs overall -
    a segment running at 2x+ the portfolio bad rate gets flagged),
  * ROC AUC + PR AUC per score (sklearn), judged against configurable
    floors and, when a baseline segment table is supplied, against
    the segment's own baseline AUC (decay is a segment-level story),
  * decision mix (approval / decline / review rates) when a decision
    column exists, so a segment being silently over-declined surfaces.

Segments with a single outcome class report AUC as not computable
rather than a misleading number. Every segment gets a status.

Run: spark-submit segment_monitoring.py
Demo: DEMO_MODE=1 spark-submit segment_monitoring.py
"""

import json
import os
from typing import Any, Dict, List, Optional

import numpy as np
import pandas as pd

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.functions import col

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
    "segment_column": os.environ.get("MM_SEGMENT_COLUMN", "channel"),
    "decision_column": os.environ.get("MM_DECISION_COLUMN", "decision"),
    "auc_amber": 0.70,          # segment AUC below this: AMBER
    "auc_red": 0.60,            # segment AUC below this: RED
    "auc_decay_alert": 0.05,    # drop vs the segment's baseline AUC
    "bad_rate_ratio_alert": 2.0,
    "min_segment_n": 200,
    "seed": 42,
}


def get_spark(app_name: str = "segment-monitoring") -> SparkSession:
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
# PURE CORES (pandas + sklearn)
# ===========================================================================
def segment_performance(df: pd.DataFrame, score_col: str, label_col: str,
                        segment_col: str,
                        decision_col: Optional[str] = None,
                        baseline_aucs: Optional[Dict[str, float]] = None,
                        auc_amber: float = 0.70, auc_red: float = 0.60,
                        auc_decay_alert: float = 0.05,
                        bad_rate_ratio_alert: float = 2.0,
                        min_segment_n: int = 200) -> List[Dict[str, Any]]:
    """PURE: per-segment performance rows with statuses and alerts.

    AUC is computed per segment with sklearn; a segment whose labels
    are single-class gets auc=None and status NOT_JUDGED for the AUC
    checks (its bad rate is still reported). baseline_aucs maps
    segment -> baseline ROC AUC for the decay check.
    """
    from sklearn.metrics import roc_auc_score, average_precision_score

    work = df.dropna(subset=[score_col, label_col, segment_col]).copy()
    overall_bad = float(work[label_col].mean()) if len(work) else 0.0
    rank = {"GREEN": 0, "AMBER": 1, "RED": 2}
    rows = []
    for seg, grp in work.groupby(segment_col):
        n = len(grp)
        bad_rate = float(grp[label_col].mean())
        ratio = (bad_rate / overall_bad) if overall_bad > 0 else 1.0
        auc = pr_auc = None
        if grp[label_col].nunique() == 2:
            auc = float(roc_auc_score(grp[label_col], grp[score_col]))
            pr_auc = float(average_precision_score(grp[label_col],
                                                   grp[score_col]))
        status, notes = "GREEN", []
        if n < min_segment_n:
            status = "NOT_JUDGED"
            notes.append(f"only {n} rows - below min_segment_n")
        else:
            if auc is not None:
                if auc < auc_red:
                    status = "RED"
                elif auc < auc_amber:
                    status = "AMBER"
                if baseline_aucs and str(seg) in baseline_aucs:
                    drop = baseline_aucs[str(seg)] - auc
                    if drop >= auc_decay_alert:
                        notes.append(
                            f"AUC decayed {drop:.3f} vs baseline "
                            f"{baseline_aucs[str(seg)]:.3f}")
                        if status == "GREEN":
                            status = "AMBER"
            if ratio >= bad_rate_ratio_alert:
                notes.append(f"bad rate {bad_rate:.1%} is {ratio:.1f}x "
                             f"the overall {overall_bad:.1%}")
                if status == "GREEN":
                    status = "AMBER"
        row: Dict[str, Any] = {
            "segment": str(seg), "n": int(n), "bad_rate": bad_rate,
            "bad_rate_ratio": ratio, "roc_auc": auc, "pr_auc": pr_auc,
            "status": status, "notes": notes}
        if decision_col and decision_col in grp.columns:
            dec = grp[decision_col].astype(str).str.upper()
            row["approval_rate"] = float((dec == "APPROVE").mean())
            row["decline_rate"] = float((dec == "DENY").mean())
            row["review_rate"] = float((dec == "REVIEW").mean())
        rows.append(row)
    return sorted(rows, key=lambda r: -r["n"])


def alerts_from_segments(rows: List[Dict[str, Any]], score_col: str,
                         period: str) -> List[str]:
    """PURE: turn non-GREEN / noted segment rows into alert strings."""
    alerts = []
    for r in rows:
        if r["status"] in ("AMBER", "RED"):
            auc_txt = (f"AUC {r['roc_auc']:.3f}" if r["roc_auc"] is not None
                       else "AUC n/a")
            alerts.append(f"{score_col} segment {r['segment']} {period} "
                          f"({r['status']}): {auc_txt}, bad rate "
                          f"{r['bad_rate']:.1%}")
        for note in r["notes"]:
            if "decayed" in note or "bad rate" in note:
                alerts.append(f"{score_col} segment {r['segment']} "
                              f"{period}: {note}")
    return alerts


# ===========================================================================
# SPARK WRAPPER
# ===========================================================================
def run_segment_monitoring(
    spark: SparkSession, baseline_source: Dict[str, Any],
    production_source: Dict[str, Any], score_fields: List[str],
    target_column: str, application_date_column: str,
    segment_column: str, decision_column: Optional[str] = None,
    auc_amber: float = 0.70, auc_red: float = 0.60,
    auc_decay_alert: float = 0.05, bad_rate_ratio_alert: float = 2.0,
    min_segment_n: int = 200,
) -> Dict[str, Any]:
    """Segment performance per score x production month.

    Baseline segment AUCs are computed once (first score's segments
    are reused as the decay reference for every score with the same
    segment values) and each month is judged against them.
    """
    baseline = read_source(spark, baseline_source, "baseline")
    production = read_source(spark, production_source, "production")
    prod = production.withColumn(
        "_period", F.date_format(col(application_date_column), "yyyy-MM"))
    periods = [r["_period"] for r in
               prod.select("_period").distinct().orderBy("_period")
               .collect()]
    cols = list(dict.fromkeys(score_fields + [target_column,
                                              segment_column]
                              + ([decision_column] if decision_column
                                 else [])))
    base_pdf = baseline.select(*cols).toPandas()

    detail, alerts = [], []
    worst = "GREEN"
    rank = {"GREEN": 0, "AMBER": 1, "RED": 2, "NOT_JUDGED": 0}
    for score in score_fields:
        base_rows = segment_performance(
            base_pdf, score, target_column, segment_column,
            decision_column, None, auc_amber, auc_red, auc_decay_alert,
            bad_rate_ratio_alert, min_segment_n)
        baseline_aucs = {r["segment"]: r["roc_auc"] for r in base_rows
                         if r["roc_auc"] is not None}
        for period in periods:
            cur = prod.filter(col("_period") == period) \
                      .select(*cols).toPandas()
            rows = segment_performance(
                cur, score, target_column, segment_column,
                decision_column, baseline_aucs, auc_amber, auc_red,
                auc_decay_alert, bad_rate_ratio_alert, min_segment_n)
            for r in rows:
                detail.append({"score": score, "period": period, **r})
                if rank.get(r["status"], 0) > rank[worst]:
                    worst = r["status"]
            alerts += alerts_from_segments(rows, score, period)
    print(f"[segments] overall {worst}; {len(alerts)} alerts")
    return {"detail": detail, "status": worst, "alerts": alerts}


# ===========================================================================
# DEMO + MAIN
# ===========================================================================
def make_demo_frames(spark: SparkSession, seed: int = 42):
    """Synthetic data where the 'partner' channel's model decays.

    Web and branch keep a strong score; in production the partner
    channel's score is shuffled toward noise - its segment AUC should
    fall toward RED while the overall number still looks passable.
    """
    rng = np.random.default_rng(seed)

    def _frame(n, date, broken_partner=False):
        channel = rng.choice(["web", "branch", "partner"],
                             p=[0.5, 0.3, 0.2], size=n)
        score = rng.normal(500, 120, n)
        p_bad = 1 / (1 + np.exp(-(score - 620) / 55))
        bad = (rng.random(n) < p_bad).astype(int)
        if broken_partner:
            mask = channel == "partner"
            score[mask] = rng.normal(500, 120, mask.sum())
        return pd.DataFrame({
            "application_date": pd.to_datetime(date),
            "fraud_score": score.round(1), "is_bad": bad,
            "channel": channel,
            "decision": np.where(score < 380, "DENY",
                                 np.where(score < 450, "REVIEW",
                                          "APPROVE"))})

    base = _frame(30_000, "2025-03-15")
    prod = _frame(15_000, "2025-09-15", broken_partner=True)
    sdf = spark.createDataFrame(pd.concat([base, prod], ignore_index=True))
    return (sdf.filter(col("application_date") < "2025-07-01"),
            sdf.filter(col("application_date") >= "2025-07-01"))


def main() -> None:
    spark = get_spark()
    cfg = CONFIG
    if os.environ.get("DEMO_MODE") == "1":
        print("[main] DEMO_MODE - partner-channel decay baked in")
        baseline, production = make_demo_frames(spark, cfg["seed"])
        cols = ["fraud_score", cfg["target_column"], cfg["segment_column"],
                cfg["decision_column"]]
        base_pdf = baseline.select(*cols).toPandas()
        prod_pdf = production.select(*cols).toPandas()
        for score in cfg["score_fields"]:
            base_rows = segment_performance(
                base_pdf, score, cfg["target_column"],
                cfg["segment_column"], cfg["decision_column"])
            baseline_aucs = {r["segment"]: r["roc_auc"]
                             for r in base_rows if r["roc_auc"]}
            rows = segment_performance(
                prod_pdf, score, cfg["target_column"],
                cfg["segment_column"], cfg["decision_column"],
                baseline_aucs, cfg["auc_amber"], cfg["auc_red"],
                cfg["auc_decay_alert"], cfg["bad_rate_ratio_alert"],
                cfg["min_segment_n"])
            for r in rows:
                print(f"  {score} segment {r['segment']}: AUC "
                      f"{r['roc_auc']:.3f} ({r['status']}), bad rate "
                      f"{r['bad_rate']:.1%}")
    else:
        result = run_segment_monitoring(
            spark, cfg["baseline_source"], cfg["production_source"],
            score_fields=cfg["score_fields"],
            target_column=cfg["target_column"],
            application_date_column=cfg["application_date_column"],
            segment_column=cfg["segment_column"],
            decision_column=cfg["decision_column"],
            auc_amber=cfg["auc_amber"], auc_red=cfg["auc_red"],
            auc_decay_alert=cfg["auc_decay_alert"],
            bad_rate_ratio_alert=cfg["bad_rate_ratio_alert"],
            min_segment_n=cfg["min_segment_n"])
        for a in result["alerts"]:
            print(f"  ALERT: {a}")
    spark.stop()


if __name__ == "__main__":
    main()
