"""
36. Score Stability Monitoring: CSI, Score-Band Migration, Decision Rates
==========================================================================
Azure Data Engineering Product | PySpark + pandas

Part of the Model Monitoring Program (with psi_monitoring,
roc_auc_monitoring, distribution_charts, calibration_monitoring,
data_quality_monitoring, segment_monitoring, monitoring_report).

PURPOSE
-------
Watch the SCORE ITSELF, period by period, against the baseline
(training / OOT) population:

  * CSI (Characteristic Stability Index) - PSI computed on the score:
    the same (current% - baseline%) * ln(current% / baseline%) formula
    over baseline-decile score bins. CSI answers "is the population
    the model is scoring drifting away from the population it was
    built on?" with the standard thresholds: < 0.10 STABLE (GREEN),
    0.10-0.25 MODERATE (AMBER), >= 0.25 SIGNIFICANT (RED).
  * Score-band migration - the population share in every score band,
    baseline vs current: WHERE the population is moving, not just
    that it moved.
  * Decision rates by band - approval / decline / review rate inside
    each band: sudden mix or decision shifts inside a band are an
    early-warning signal even before outcomes mature.

Every result carries a GREEN / AMBER / RED status and alerts - the
program report and the Power BI dashboard consume these directly.

Run: spark-submit score_stability_monitoring.py
Demo: DEMO_MODE=1 spark-submit score_stability_monitoring.py
"""

import json
import math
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
    "application_date_column": os.environ.get("MM_DATE_COLUMN",
                                              "application_date"),
    "decision_column": os.environ.get("MM_DECISION_COLUMN", "decision"),
    "num_bins": 10,
    "csi_amber": 0.10,
    "csi_red": 0.25,
    "band_shift_alert": 0.05,   # band share move (points) worth an alert
    "seed": 42,
}


def get_spark(app_name: str = "score-stability-monitoring") -> SparkSession:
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
def csi_status(csi: float, amber: float = 0.10, red: float = 0.25) -> str:
    """RAG status for a CSI (or PSI) value at the standard thresholds."""
    if csi >= red:
        return "RED"
    if csi >= amber:
        return "AMBER"
    return "GREEN"


def compute_csi(baseline_scores: pd.Series, current_scores: pd.Series,
                num_bins: int = 10, amber: float = 0.10,
                red: float = 0.25) -> Dict[str, Any]:
    """PURE: CSI of current vs baseline score distributions + band table.

    Bins are baseline quantiles (outer bins open-ended). Shares use the
    same +0.5 count smoothing as the PSI module so empty bins cannot
    blow up the logarithm. The band table shows both shares per bin so
    migration is visible, and the largest absolute band shift.
    """
    base = baseline_scores.dropna().astype(float)
    cur = current_scores.dropna().astype(float)
    if len(base) == 0 or len(cur) == 0:
        raise ValueError("empty baseline or current score series")
    edges = np.unique(np.quantile(
        base, [i / num_bins for i in range(1, num_bins)]))
    if len(edges) == 0:
        raise ValueError("baseline scores have no spread - cannot bin")

    def _shares(s: pd.Series) -> np.ndarray:
        idx = np.searchsorted(edges, s.to_numpy(), side="right")
        counts = np.bincount(idx, minlength=len(edges) + 1).astype(float)
        return counts

    base_counts, cur_counts = _shares(base), _shares(cur)
    base_pct = (base_counts + 0.5) / (len(base) + 0.5 * len(base_counts))
    cur_pct = (cur_counts + 0.5) / (len(cur) + 0.5 * len(cur_counts))
    csi = float(np.sum((cur_pct - base_pct) * np.log(cur_pct / base_pct)))

    bounds = [-math.inf] + list(edges) + [math.inf]
    bands = []
    for i in range(len(base_counts)):
        bands.append({
            "band": i + 1,
            "score_min": None if math.isinf(bounds[i]) else float(bounds[i]),
            "score_max": (None if math.isinf(bounds[i + 1])
                          else float(bounds[i + 1])),
            "baseline_share": float(base_counts[i] / len(base)),
            "current_share": float(cur_counts[i] / len(cur)),
            "shift": float(cur_counts[i] / len(cur)
                           - base_counts[i] / len(base)),
        })
    max_shift = max(bands, key=lambda b: abs(b["shift"]))
    return {"csi": csi, "status": csi_status(csi, amber, red),
            "bands": bands, "max_shift_band": max_shift["band"],
            "max_shift": max_shift["shift"],
            "edges": [float(e) for e in edges]}


def band_decision_rates(df: pd.DataFrame, score_col: str,
                        decision_col: str, edges: List[float]
                        ) -> List[Dict[str, Any]]:
    """PURE: population share + decision mix inside each score band.

    Decisions are the strategy's own values (APPROVE / DENY / REVIEW by
    default); any other value is counted under 'other'.
    """
    if decision_col not in df.columns:
        return []
    work = df[[score_col, decision_col]].dropna(subset=[score_col]).copy()
    idx = np.searchsorted(np.array(edges), work[score_col].astype(float)
                          .to_numpy(), side="right")
    work["band"] = idx + 1
    total = len(work)
    out = []
    for band, grp in work.groupby("band"):
        dec = grp[decision_col].astype(str).str.upper()
        out.append({
            "band": int(band), "n": int(len(grp)),
            "share": float(len(grp) / total) if total else 0.0,
            "approval_rate": float((dec == "APPROVE").mean()),
            "decline_rate": float((dec == "DENY").mean()),
            "review_rate": float((dec == "REVIEW").mean()),
        })
    return out


# ===========================================================================
# SPARK WRAPPER
# ===========================================================================
def run_score_stability(
    spark: SparkSession, baseline_source: Dict[str, Any],
    production_source: Dict[str, Any], score_fields: List[str],
    application_date_column: str, decision_column: Optional[str] = None,
    num_bins: int = 10, csi_amber: float = 0.10, csi_red: float = 0.25,
    band_shift_alert: float = 0.05,
) -> Dict[str, Any]:
    """Score stability for every score field x production month.

    Scores are collected month by month (never the whole table at
    once), CSI is computed against the full baseline, and the latest
    month also gets band-level decision rates when a decision column
    is available. Returns detail rows, per-score latest status, alerts.
    """
    baseline = read_source(spark, baseline_source, "baseline")
    production = read_source(spark, production_source, "production")
    prod = production.withColumn(
        "_period", F.date_format(col(application_date_column), "yyyy-MM"))
    periods = [r["_period"] for r in
               prod.select("_period").distinct().orderBy("_period")
               .collect()]
    base_pdf = baseline.select(*score_fields).toPandas()

    detail, alerts, latest_status = [], [], {}
    for score in score_fields:
        base_scores = base_pdf[score]
        for period in periods:
            month = prod.filter(col("_period") == period)
            cur_scores = month.select(score).toPandas()[score]
            res = compute_csi(base_scores, cur_scores, num_bins,
                              csi_amber, csi_red)
            detail.append({"score": score, "period": period,
                           "csi": res["csi"], "status": res["status"],
                           "max_shift_band": res["max_shift_band"],
                           "max_shift": res["max_shift"]})
            latest_status[score] = res["status"]
            if res["status"] != "GREEN":
                alerts.append(
                    f"{score} {period}: CSI {res['csi']:.3f} "
                    f"({res['status']}) - scored population is drifting "
                    "from baseline")
            if abs(res["max_shift"]) >= band_shift_alert:
                alerts.append(
                    f"{score} {period}: band {res['max_shift_band']} "
                    f"share moved {res['max_shift']:+.1%} vs baseline")
            if period == periods[-1] and decision_column:
                edges = res["edges"]
                dec_pdf = month.select(score, decision_column).toPandas()
                rates = band_decision_rates(dec_pdf, score,
                                            decision_column, edges)
                for r in rates:
                    detail.append({"score": score, "period": period,
                                   "kind": "band_decisions", **r})
    overall = ("RED" if "RED" in latest_status.values() else
               "AMBER" if "AMBER" in latest_status.values() else "GREEN")
    print(f"[score stability] overall {overall}; {len(alerts)} alerts")
    return {"detail": detail, "latest_status": latest_status,
            "status": overall, "alerts": alerts}


# ===========================================================================
# DEMO + MAIN
# ===========================================================================
def make_demo_frames(spark: SparkSession, seed: int = 42):
    """Synthetic baseline + 3 production months with drift baked in.

    Scores slide down month by month (population getting riskier), so
    CSI should move GREEN -> AMBER -> RED across the periods.
    """
    rng = np.random.default_rng(seed)
    n_base = 20_000
    base = pd.DataFrame({
        "application_date": pd.to_datetime("2025-03-15"),
        "fraud_score": rng.normal(650, 55, n_base).round(1),
        "decision": "APPROVE"})
    frames = [base]
    for i, (month, shift) in enumerate(
            [("2025-07", -6), ("2025-08", -16), ("2025-09", -30)]):
        n = 8_000
        scores = rng.normal(650 + shift, 58, n).round(1)
        frames.append(pd.DataFrame({
            "application_date": pd.to_datetime(f"{month}-15"),
            "fraud_score": scores,
            "decision": np.where(scores < 560, "DENY",
                                 np.where(scores < 600, "REVIEW",
                                          "APPROVE"))}))
    all_df = pd.concat(frames, ignore_index=True)
    sdf = spark.createDataFrame(all_df)
    baseline = sdf.filter(col("application_date") < "2025-07-01")
    production = sdf.filter(col("application_date") >= "2025-07-01")
    return baseline, production


def main() -> None:
    spark = get_spark()
    cfg = CONFIG
    if os.environ.get("DEMO_MODE") == "1":
        print("[main] DEMO_MODE - synthetic data with drift baked in")
        baseline, production = make_demo_frames(spark, cfg["seed"])
        base_pdf = baseline.select(*cfg["score_fields"]).toPandas()
        prod = production.withColumn(
            "_period", F.date_format(col(cfg["application_date_column"]),
                                     "yyyy-MM"))
        # Run the pure flow directly on the demo frames.
        result = {"detail": [], "alerts": [], "latest_status": {}}
        for score in cfg["score_fields"]:
            for period in ["2025-07", "2025-08", "2025-09"]:
                cur = prod.filter(col("_period") == period) \
                          .select(score).toPandas()[score]
                res = compute_csi(base_pdf[score], cur, cfg["num_bins"],
                                  cfg["csi_amber"], cfg["csi_red"])
                result["detail"].append(
                    {"score": score, "period": period, "csi": res["csi"],
                     "status": res["status"]})
                result["latest_status"][score] = res["status"]
                print(f"  {score} {period}: CSI {res['csi']:.3f} "
                      f"({res['status']})")
        statuses = result["latest_status"].values()
        result["status"] = ("RED" if "RED" in statuses else
                            "AMBER" if "AMBER" in statuses else "GREEN")
        print(f"[score stability] demo overall: {result['status']}")
    else:
        result = run_score_stability(
            spark, cfg["baseline_source"], cfg["production_source"],
            score_fields=cfg["score_fields"],
            application_date_column=cfg["application_date_column"],
            decision_column=cfg["decision_column"],
            num_bins=cfg["num_bins"], csi_amber=cfg["csi_amber"],
            csi_red=cfg["csi_red"],
            band_shift_alert=cfg["band_shift_alert"])
        for a in result["alerts"]:
            print(f"  ALERT: {a}")
    spark.stop()


if __name__ == "__main__":
    main()
