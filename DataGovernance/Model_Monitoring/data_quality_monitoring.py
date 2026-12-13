"""
38. Data Quality Monitoring: Missing, Out-of-Range, New Categories
==================================================================
Azure Data Engineering Product | PySpark + pandas

Part of the Model Monitoring Program (with psi_monitoring,
roc_auc_monitoring, distribution_charts, score_stability_monitoring,
calibration_monitoring, segment_monitoring, monitoring_report).

PURPOSE
-------
Most "model problems" are actually DATA problems: a feed starts
sending nulls, a source system changes its scale, a new category
appears that the model never saw in training. This module checks
every model INPUT feature, per production period, against baseline:

  * Missing rate      - share of nulls now vs baseline (delta judged).
  * Out-of-range rate - numeric: share of values outside the baseline
                        [min, max] envelope.
  * New-category rate - categorical: share of rows whose value never
                        appeared in baseline (the model is scoring
                        inputs it has never seen).

Each check gets a GREEN / AMBER / RED status from configurable
thresholds, and the alerts say which feature, which check, and how
bad - so a data issue is caught at the input layer before anyone
blames (or retrains) the model.

Run: spark-submit data_quality_monitoring.py
Demo: DEMO_MODE=1 spark-submit data_quality_monitoring.py
"""

import json
import os
from typing import Any, Dict, List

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
    "feature_columns": json.loads(os.environ.get("MM_FEATURES_JSON", """[
        "email_age_days", "device_age_days", "ssn_applications_7d",
        "bureau_score", "ip_country", "id_verified"
    ]""")),
    "categorical_columns": ["ip_country", "id_verified"],
    "application_date_column": os.environ.get("MM_DATE_COLUMN",
                                              "application_date"),
    # Status thresholds (rates are shares, deltas are points)
    "missing_delta_amber": 0.02, "missing_delta_red": 0.05,
    "oor_amber": 0.01, "oor_red": 0.05,
    "newcat_amber": 0.01, "newcat_red": 0.05,
    "seed": 42,
}

_THRESHOLDS = ("missing_delta_amber", "missing_delta_red", "oor_amber",
               "oor_red", "newcat_amber", "newcat_red")


def get_spark(app_name: str = "data-quality-monitoring") -> SparkSession:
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
def _rag(value: float, amber: float, red: float) -> str:
    if value >= red:
        return "RED"
    if value >= amber:
        return "AMBER"
    return "GREEN"


def baseline_feature_profile(baseline: pd.DataFrame,
                             feature_columns: List[str],
                             categorical_columns: List[str]
                             ) -> Dict[str, Dict[str, Any]]:
    """PURE: per-feature baseline facts the checks compare against.

    Numeric: missing rate + [min, max] envelope. Categorical: missing
    rate + the set of categories seen in baseline.
    """
    profile = {}
    for f in feature_columns:
        s = baseline[f]
        entry: Dict[str, Any] = {
            "type": ("categorical" if f in categorical_columns
                     else "numeric"),
            "missing_rate": float(s.isna().mean()) if len(s) else 0.0,
        }
        if f in categorical_columns:
            entry["categories"] = set(s.dropna().astype(str).unique())
        else:
            clean = pd.to_numeric(s, errors="coerce").dropna()
            entry["min"] = float(clean.min()) if len(clean) else None
            entry["max"] = float(clean.max()) if len(clean) else None
        profile[f] = entry
    return profile


def feature_quality_checks(current: pd.DataFrame,
                           profile: Dict[str, Dict[str, Any]],
                           thresholds: Dict[str, float]
                           ) -> List[Dict[str, Any]]:
    """PURE: run the three checks for every feature on one period.

    Returns one row per feature with each check's value + status and
    the feature's worst status. Threshold keys: missing_delta_amber /
    _red (points above baseline), oor_amber / _red, newcat_amber / _red.
    """
    rank = {"GREEN": 0, "AMBER": 1, "RED": 2}
    rows = []
    for f, base in profile.items():
        s = current[f]
        n = len(s)
        missing = float(s.isna().mean()) if n else 0.0
        missing_delta = missing - base["missing_rate"]
        row: Dict[str, Any] = {
            "feature": f, "type": base["type"], "n": int(n),
            "missing_rate": missing,
            "missing_delta": missing_delta,
            "missing_status": _rag(missing_delta,
                                   thresholds["missing_delta_amber"],
                                   thresholds["missing_delta_red"]),
            "oor_rate": None, "oor_status": None,
            "newcat_rate": None, "newcat_status": None,
        }
        worst = row["missing_status"]
        if base["type"] == "numeric" and base["min"] is not None:
            clean = pd.to_numeric(s, errors="coerce").dropna()
            oor = (float(((clean < base["min"]) |
                          (clean > base["max"])).mean())
                   if len(clean) else 0.0)
            row["oor_rate"] = oor
            row["oor_status"] = _rag(oor, thresholds["oor_amber"],
                                     thresholds["oor_red"])
            if rank[row["oor_status"]] > rank[worst]:
                worst = row["oor_status"]
        if base["type"] == "categorical":
            present = s.dropna().astype(str)
            newcat = (float((~present.isin(base["categories"])).mean())
                      if len(present) else 0.0)
            row["newcat_rate"] = newcat
            row["newcat_status"] = _rag(newcat,
                                         thresholds["newcat_amber"],
                                         thresholds["newcat_red"])
            if rank[row["newcat_status"]] > rank[worst]:
                worst = row["newcat_status"]
        row["status"] = worst
        rows.append(row)
    return rows


# ===========================================================================
# SPARK WRAPPER
# ===========================================================================
def run_data_quality(
    spark: SparkSession, baseline_source: Dict[str, Any],
    production_source: Dict[str, Any], feature_columns: List[str],
    categorical_columns: List[str], application_date_column: str,
    thresholds: Dict[str, float],
) -> Dict[str, Any]:
    """Data-quality checks for every feature x production month."""
    baseline = read_source(spark, baseline_source, "baseline")
    production = read_source(spark, production_source, "production")
    prod = production.withColumn(
        "_period", F.date_format(col(application_date_column), "yyyy-MM"))
    periods = [r["_period"] for r in
               prod.select("_period").distinct().orderBy("_period")
               .collect()]
    profile = baseline_feature_profile(
        baseline.select(*feature_columns).toPandas(), feature_columns,
        categorical_columns)

    detail, alerts, latest_status = [], [], "GREEN"
    rank = {"GREEN": 0, "AMBER": 1, "RED": 2}
    for period in periods:
        cur = prod.filter(col("_period") == period) \
                  .select(*feature_columns).toPandas()
        for row in feature_quality_checks(cur, profile, thresholds):
            detail.append({"period": period, **row})
            if rank[row["status"]] > rank[latest_status]:
                latest_status = row["status"]
            if row["status"] != "GREEN":
                problems = []
                if row["missing_status"] != "GREEN":
                    problems.append(
                        f"missing rate {row['missing_rate']:.1%} "
                        f"(+{row['missing_delta']:.1%} vs baseline)")
                if row["oor_status"] not in (None, "GREEN"):
                    problems.append(
                        f"out-of-range rate {row['oor_rate']:.1%}")
                if row["newcat_status"] not in (None, "GREEN"):
                    problems.append(
                        f"new-category rate {row['newcat_rate']:.1%}")
                alerts.append(f"{row['feature']} {period} "
                              f"({row['status']}): " + "; ".join(problems))
    print(f"[data quality] overall {latest_status}; {len(alerts)} alerts")
    return {"detail": detail, "status": latest_status, "alerts": alerts}


# ===========================================================================
# DEMO + MAIN
# ===========================================================================
def make_demo_frames(spark: SparkSession, seed: int = 42):
    """Synthetic data where one feed breaks in the last month.

    September: email_age_days goes 25% missing (a feed failure) and a
    new ip_country 'BR' appears - both should flag RED/AMBER while the
    healthy features stay GREEN.
    """
    rng = np.random.default_rng(seed)

    def _frame(n, date, broken=False):
        email_age = (rng.power(0.5, n) * 1500).astype(float)
        if broken:
            email_age[rng.random(n) < 0.25] = np.nan
        country = rng.choice(["US", "GB", "IN"],
                             p=[0.85, 0.08, 0.07], size=n).astype(object)
        if broken:
            country[rng.random(n) < 0.04] = "BR"
        return pd.DataFrame({
            "application_date": pd.to_datetime(date),
            "email_age_days": email_age,
            "device_age_days": (rng.power(0.5, n) * 900),
            "ssn_applications_7d": rng.integers(0, 4, n),
            "bureau_score": rng.normal(665, 55, n),
            "ip_country": country,
            "id_verified": rng.integers(0, 2, n)})

    base = _frame(20_000, "2025-03-15")
    prod = pd.concat([_frame(8_000, "2025-08-15"),
                      _frame(8_000, "2025-09-15", broken=True)],
                     ignore_index=True)
    sdf = spark.createDataFrame(pd.concat([base, prod], ignore_index=True))
    return (sdf.filter(col("application_date") < "2025-07-01"),
            sdf.filter(col("application_date") >= "2025-07-01"))


def main() -> None:
    spark = get_spark()
    cfg = CONFIG
    thresholds = {k: cfg[k] for k in _THRESHOLDS}
    if os.environ.get("DEMO_MODE") == "1":
        print("[main] DEMO_MODE - synthetic feed failure baked in")
        baseline, production = make_demo_frames(spark, cfg["seed"])
        profile = baseline_feature_profile(
            baseline.select(*cfg["feature_columns"]).toPandas(),
            cfg["feature_columns"], cfg["categorical_columns"])
        prod = production.withColumn(
            "_period", F.date_format(col(cfg["application_date_column"]),
                                     "yyyy-MM"))
        for period in ["2025-08", "2025-09"]:
            cur = prod.filter(col("_period") == period) \
                      .select(*cfg["feature_columns"]).toPandas()
            for row in feature_quality_checks(cur, profile, thresholds):
                if row["status"] != "GREEN":
                    print(f"  {row['feature']} {period}: {row['status']} "
                          f"(missing {row['missing_rate']:.1%}, "
                          f"newcat {row['newcat_rate']})")
        print("[data quality] demo done - September flags are the "
              "baked-in feed failure")
    else:
        result = run_data_quality(
            spark, cfg["baseline_source"], cfg["production_source"],
            feature_columns=cfg["feature_columns"],
            categorical_columns=cfg["categorical_columns"],
            application_date_column=cfg["application_date_column"],
            thresholds=thresholds)
        for a in result["alerts"]:
            print(f"  ALERT: {a}")
    spark.stop()


if __name__ == "__main__":
    main()
