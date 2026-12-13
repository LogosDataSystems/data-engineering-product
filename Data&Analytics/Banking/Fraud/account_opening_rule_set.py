"""
34. Account Opening Rule Set: Tiered Deny / Review / Approve Decisioning
=========================================================================
Azure Data Engineering Product | PySpark + pandas

PURPOSE
-------
Build an account-originations (account opening) fraud RULE SET the way a
senior fraud analyst would: mine the rules from HISTORICAL (training) data,
prove them on a later OUT-OF-TIME (OOT) window, and deploy them as a
three-tier decision strategy -

    HIGH risk   -> DENY     (rule fraud rate at/above the deny threshold)
    MEDIUM risk -> REVIEW   (elevated fraud rate: manual review / step-up)
    LOW risk    -> APPROVE  (no deny or review rule fires)

The optimization goal is explicit: capture most of the fraud while keeping
the FALSE POSITIVE RATE low, so the APPROVAL RATE stays high and the
DECLINE and IN-REVIEW rates stay low. A GBT model is trained alongside as
an accuracy benchmark ("ceiling") - the rules remain the deliverable
because they are explainable to business users, auditors and regulators.

FLOW
----
STEP 1  Load the training window and the OOT window; ASSERT the OOT
        window starts strictly after the training window ends (a rule set
        validated on data from before it was built proves nothing).
STEP 2  Profile every feature against the fraud target (quantile binning,
        lift, Information Value), generate candidate rules, and greedily
        select a set that maximizes fraud capture under a hard FPR budget.
STEP 3  Tier every selected rule by its training fraud rate
        (DENY / REVIEW / drop), then apply the tiered strategy to BOTH
        windows and report, per rule and overall: fraud capture rate,
        fraud rate, false positive rate, decline rate, in-review rate and
        approval rate - with train-vs-OOT degradation flags.
STEP 4  Write the model-risk analysis report (Markdown) for governance /
        model risk tracking.
MONITOR Post-deployment: monitor_rule_performance() recomputes the same
        metrics on live production data and alerts when the strategy
        drifts - declining too many good applicants, approving too much
        fraud, or a deny rule decaying below its tier floor.

INPUTS REQUIRED
---------------
  1. HISTORICAL DATA - account-opening applications with applicant,
     device, identity, velocity and bureau features (one source dict).
  2. FRAUD LABEL - the binary target column (1 = confirmed fraud,
     0 = good), an explicit required argument; labels assumed mature.
  3. TRAINING + OOT SEGMENTATION BY TIMEFRAME - either two sources
     (training / OOT) or ONE historical source segmented by explicit
     timeframe boundaries (train_start, train_end, oot_start, oot_end)
     on the application timestamp. The OOT timeframe must start after
     the training timeframe ends; this is asserted in code.

OUTPUT EXPECTED
---------------
  1. The RULE SET - rule ID, human-readable condition, tier
     (DENY / REVIEW / APPROVE by precedence) and rationale.
  2. PER-RULE PERFORMANCE on training AND OOT - fraud capture rate,
     fraud rate, false positive rate, precision, lift, incremental
     capture, and each rule's contribution to the overall decline rate
     and in-review rate.
  3. OVERALL STRATEGY PERFORMANCE on training AND OOT - approval rate,
     decline rate, in-review rate, fraud capture, FPR, residual fraud
     inside approvals, confusion matrix / F1 / MCC, degradation flags.
  4. ANALYSIS REPORT (Markdown) for MODEL RISK TRACKING and ANALYTICS
     LEADERS - executive summary up top, full technical detail below.

Run: spark-submit account_opening_rule_set.py
Demo (synthetic account-opening data, train + OOT windows):
     DEMO_MODE=1 spark-submit account_opening_rule_set.py
"""

import json
import math
import os
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.functions import col, expr, when

# ---------------------------------------------------------------------------
# CONFIGURATION (defaults; every value can be overridden via environment,
# and every analysis function takes its inputs as explicit arguments -
# main() passes these values down, nothing is read from globals mid-flow)
# ---------------------------------------------------------------------------
CONFIG = {
    # --- Inputs: one applications source per time window ---
    # Each source: {"type": "hive"|"jdbc"|"delta"|"parquet"|"csv"|"json",
    #               "table": ... (hive/jdbc) or "path": ... (files),
    #               "options": {...}, "filter": optional SQL filter}
    "training_source": json.loads(os.environ.get(
        "AO_TRAINING_SOURCE_JSON",
        '{"type": "hive", "table": "risk.account_applications_train"}')),
    "oot_source": json.loads(os.environ.get(
        "AO_OOT_SOURCE_JSON",
        '{"type": "hive", "table": "risk.account_applications_oot"}')),
    # --- Alternative input: ONE historical source segmented by timeframe.
    # Set AO_HISTORICAL_SOURCE_JSON to use it; the timeframe boundaries
    # below then decide what is training and what is OOT. Windows are
    # [start, end) - start inclusive, end exclusive - so adjacent
    # windows (train_end == oot_start) share no application.
    "historical_source": json.loads(os.environ.get(
        "AO_HISTORICAL_SOURCE_JSON", "null")),
    "train_start": os.environ.get("AO_TRAIN_START", "2025-01-01"),
    "train_end": os.environ.get("AO_TRAIN_END", "2025-07-01"),
    "oot_start": os.environ.get("AO_OOT_START", "2025-07-01"),
    "oot_end": os.environ.get("AO_OOT_END", "2025-10-01"),
    # --- Inputs: target, timestamp, features ---
    "target_column": os.environ.get("AO_TARGET", "is_fraud"),
    "application_date_column": os.environ.get("AO_DATE_COLUMN",
                                              "application_date"),
    "feature_columns": json.loads(os.environ.get("AO_FEATURES_JSON", """[
        "email_age_days", "device_age_days", "ssn_applications_7d",
        "device_applications_24h", "address_mismatch", "phone_tenure_months",
        "bureau_score", "ip_country", "id_verified", "funding_amount"
    ]""")),
    "categorical_columns": ["ip_country"],
    "segment_column": os.environ.get("AO_SEGMENT_COLUMN", "ip_country"),
    # --- Rule-mining controls (Step 2) ---
    "num_bins": 10,               # quantile bins per numeric feature
    "min_support": 200,           # a rule must fire on at least this many rows
    "min_lift": 3.0,              # a rule's fraud rate must beat base rate x3
    "max_fpr": 0.02,              # HARD budget: flagged-population FPR <= 2%
    "max_rules": 15,              # stop adding rules after this many
    "target_capture_goal": 0.80,  # stop once 80% of fraud is captured
    "seed": 42,
    # --- Decision tiers (Step 3): by a rule's fraud rate ---
    "deny_fraud_rate": 0.20,      # >= 20% fraud rate  -> DENY tier
    "review_fraud_rate": 0.03,    # >= 3% fraud rate   -> REVIEW tier
    # --- Monitoring alert thresholds ---
    "alert_decline_rate_rise": 0.02,   # points above baseline -> alert
    "alert_review_rate_rise": 0.03,    # points above baseline -> alert
    "alert_approved_fraud_multiplier": 1.5,  # x baseline approved fraud rate
    # --- Model-risk report output ---
    "report_path": os.environ.get("AO_REPORT_PATH",
                                  "account_opening_model_risk_report.md"),
}


# ---------------------------------------------------------------------------
# SPARK SESSION
# ---------------------------------------------------------------------------
def get_spark(app_name: str = "account-opening-rule-set") -> SparkSession:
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


# ===========================================================================
# STEP 1 - LOAD THE TWO TIME WINDOWS + ENFORCE THE TIME SPLIT
# ===========================================================================
def read_source(spark: SparkSession, source: Dict[str, Any],
                label: str) -> DataFrame:
    """Read ONE data source according to its type - the 'pull logic'.

    Supported types: hive (metastore table), jdbc (any RDBMS), and file
    formats on the lake (delta / parquet / csv / json). Credentials come
    from the environment - never hardcoded.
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
        reader = spark.read.format(stype).options(**source.get("options", {}))
        df = reader.load(source["path"])
    else:
        raise ValueError(f"unsupported source type: {stype}")
    if source.get("filter"):
        df = df.filter(source["filter"])
    print(f"[STEP 1] {label}: {df.count()} rows pulled ({stype})")
    return df


def validate_time_split(train_start, train_end, oot_start, oot_end) -> None:
    """PURE: enforce that the OOT window is strictly after training.

    Raises ValueError on any overlap or inversion. This is the single
    most important honesty check in the module: rules must be validated
    on applications that arrived AFTER the data they were built from,
    otherwise every OOT number is leakage, not evidence.
    """
    if train_start is None or oot_start is None:
        raise ValueError("empty training or OOT window - nothing to validate")
    if not train_start <= train_end:
        raise ValueError(f"training window inverted: {train_start} > {train_end}")
    if not oot_start <= oot_end:
        raise ValueError(f"OOT window inverted: {oot_start} > {oot_end}")
    if oot_start <= train_end:
        raise ValueError(
            f"OOT window must start AFTER the training window ends: "
            f"training ends {train_end}, OOT starts {oot_start}")


def check_time_split(train_df: DataFrame, oot_df: DataFrame,
                     application_date_column: str) -> Dict[str, Any]:
    """STEP 1 check: read both windows' date ranges and validate them."""
    def _range(df: DataFrame) -> Tuple[Any, Any]:
        row = df.agg(F.min(application_date_column).alias("lo"),
                     F.max(application_date_column).alias("hi")).collect()[0]
        return row["lo"], row["hi"]

    train_lo, train_hi = _range(train_df)
    oot_lo, oot_hi = _range(oot_df)
    validate_time_split(train_lo, train_hi, oot_lo, oot_hi)
    windows = {"train_start": str(train_lo), "train_end": str(train_hi),
               "oot_start": str(oot_lo), "oot_end": str(oot_hi)}
    print(f"[STEP 1] time split OK: train {train_lo}..{train_hi} "
          f"< OOT {oot_lo}..{oot_hi}")
    return windows


def validate_timeframes(train_start: str, train_end: str,
                        oot_start: str, oot_end: str) -> None:
    """PURE: validate explicit timeframe boundaries for segmentation.

    Windows are [start, end) - start inclusive, end exclusive - so the
    ordering rule is: train_start < train_end <= oot_start < oot_end.
    Adjacent windows (train_end == oot_start) are valid and share no
    application; any overlap or inversion raises ValueError. Accepts
    ISO date/datetime strings (or date objects) - anything orderable
    after string conversion works because ISO sorts chronologically.
    """
    ts, te, os_, oe = (str(train_start), str(train_end),
                       str(oot_start), str(oot_end))
    if not ts < te:
        raise ValueError(f"training timeframe inverted: {ts} .. {te}")
    if not os_ < oe:
        raise ValueError(f"OOT timeframe inverted: {os_} .. {oe}")
    if te > os_:
        raise ValueError(
            f"timeframes overlap or are out of order: training ends "
            f"{te} (exclusive) but OOT starts {os_} - the OOT timeframe "
            "must start at or after the training timeframe ends")


def segment_train_oot(df: DataFrame, application_date_column: str,
                      train_start: str, train_end: str,
                      oot_start: str, oot_end: str
                      ) -> Tuple[DataFrame, DataFrame]:
    """STEP 1 (single-source path): segment ONE historical dataset into
    training and OOT DataFrames by explicit timeframe boundaries.

    Boundaries are validated first (validate_timeframes), each window
    is [start, end) on the application timestamp, and the observed
    min/max dates of the segmented frames are then re-validated with
    check_time_split by the caller - so the split is proven twice: on
    the declared boundaries and on the data itself.
    """
    validate_timeframes(train_start, train_end, oot_start, oot_end)
    d = col(application_date_column)
    train = df.filter((d >= F.lit(train_start)) & (d < F.lit(train_end)))
    oot = df.filter((d >= F.lit(oot_start)) & (d < F.lit(oot_end)))
    print(f"[STEP 1] segmented by timeframe: train [{train_start}, "
          f"{train_end}) = {train.count()} rows; OOT [{oot_start}, "
          f"{oot_end}) = {oot.count()} rows")
    return train, oot


# ===========================================================================
# DEMO DATA (used only when DEMO_MODE=1 - makes the module self-running)
# ===========================================================================
def _demo_window(spark: SparkSession, n: int, start_date: str, days: int,
                 seed: int) -> DataFrame:
    """One synthetic account-opening window with learnable fraud signal.

    Fraud probability rises with brand-new email/device, SSN and device
    application velocity, address mismatch, short phone tenure, high-risk
    IP country and unverified ID - the classic account-opening signals a
    rule set should rediscover in Step 2.
    """
    rnd = F.rand(seed)
    df = (spark.range(n)
          .withColumn("application_date",
                      F.date_add(F.lit(start_date),
                                 (rnd * days).cast("int")))
          .withColumn("email_age_days", (F.pow(F.rand(seed + 1), 2) * 1500).cast("int"))
          .withColumn("device_age_days", (F.pow(F.rand(seed + 2), 2) * 900).cast("int"))
          .withColumn("ssn_applications_7d", (F.pow(F.rand(seed + 3), 3) * 6).cast("int"))
          .withColumn("device_applications_24h", (F.pow(F.rand(seed + 4), 3) * 5).cast("int"))
          .withColumn("address_mismatch", when(F.rand(seed + 5) < 0.08, 1).otherwise(0))
          .withColumn("phone_tenure_months", (F.rand(seed + 6) * 60).cast("int"))
          .withColumn("bureau_score", (F.randn(seed + 7) * 55 + 665).cast("int"))
          .withColumn("ip_country", when(rnd < 0.84, "US")
                      .when(rnd < 0.90, "GB").when(rnd < 0.95, "IN")
                      .when(rnd < 0.98, "NG").otherwise("RU"))
          .withColumn("id_verified", when(F.rand(seed + 8) < 0.93, 1).otherwise(0))
          .withColumn("funding_amount",
                      F.round(F.exp(F.randn(seed + 9) * 0.8 + 5.0), 2))
          .drop("id"))
    risk = (
        when(col("email_age_days") < 30, 0.10).otherwise(0.0)
        + when(col("ssn_applications_7d") >= 3, 0.22).otherwise(0.0)
        + when(col("device_applications_24h") >= 3, 0.15).otherwise(0.0)
        + when(col("address_mismatch") == 1, 0.12).otherwise(0.0)
        + when(col("phone_tenure_months") < 3, 0.06).otherwise(0.0)
        + when(col("ip_country").isin("NG", "RU"), 0.12).otherwise(0.0)
        + when(col("id_verified") == 0, 0.10).otherwise(0.0)
        + when(col("device_age_days") < 7, 0.06).otherwise(0.0)
        + F.lit(0.004))  # background fraud rate
    return df.withColumn(
        "is_fraud", when(F.rand(seed + 10) < risk, 1).otherwise(0))


def make_demo_datasets(spark: SparkSession,
                       seed: int = 42) -> Tuple[DataFrame, DataFrame]:
    """Demo train (Jan-Jun 2025) and OOT (Jul-Sep 2025) windows."""
    train = _demo_window(spark, 60_000, "2025-01-01", 181, seed)
    oot = _demo_window(spark, 30_000, "2025-07-01", 92, seed + 1000)
    return train, oot


def make_demo_history(spark: SparkSession, seed: int = 42) -> DataFrame:
    """Demo SINGLE historical dataset (Jan-Sep 2025, one frame).

    Used to demonstrate the timeframe-segmentation input path: main()
    cuts this one frame into training [2025-01-01, 2025-07-01) and OOT
    [2025-07-01, 2025-10-01) with segment_train_oot().
    """
    return _demo_window(spark, 90_000, "2025-01-01", 273, seed)


# ===========================================================================
# STEP 2 - STATISTICAL PROFILING + RULE INDUCTION (on TRAINING data only)
# ===========================================================================
def metrics_from_counts(tp: int, fp: int, tn: int, fn: int) -> Dict[str, float]:
    """All headline measures from a confusion matrix (pure Python).

    precision = TP/(TP+FP) - of everything flagged, how much is fraud.
    recall    = TP/(TP+FN) - fraud capture: share of ALL fraud found.
    FPR       = FP/(FP+TN) - share of good applicants wrongly flagged;
                THE budget metric for this module.
    MCC       = Matthews correlation - honest single score on imbalanced
                data where accuracy lies.
    """
    total = tp + fp + tn + fn
    precision = tp / (tp + fp) if (tp + fp) else 0.0
    recall = tp / (tp + fn) if (tp + fn) else 0.0
    specificity = tn / (tn + fp) if (tn + fp) else 0.0
    prevalence = (tp + fn) / total if total else 0.0
    mcc_den = math.sqrt((tp + fp) * (tp + fn) * (tn + fp) * (tn + fn))
    return {
        "total": total, "prevalence": prevalence,
        "accuracy": (tp + tn) / total if total else 0.0,
        "precision": precision, "recall": recall,
        "specificity": specificity, "fpr": 1.0 - specificity,
        "fnr": 1.0 - recall,
        "f1": (2 * precision * recall / (precision + recall)
               if (precision + recall) else 0.0),
        "balanced_accuracy": (recall + specificity) / 2,
        "mcc": ((tp * tn - fp * fn) / mcc_den if mcc_den else 0.0),
        "lift": (precision / prevalence if prevalence else 0.0),
    }


def _bin_stats(df: DataFrame, group_expr, target: str) -> List[Dict[str, Any]]:
    """Per-group target statistics + Information Value contribution.

    IV per bin: (%fraud_i - %good_i) * ln(%fraud_i / %good_i).
    Total IV per feature: <0.02 useless, 0.1-0.3 medium, >0.3 strong.
    Smoothing (+0.5) avoids log(0) on empty bins.
    """
    rows = (df.groupBy(group_expr.alias("grp"))
            .agg(F.count("*").alias("n"),
                 F.sum(target).alias("pos"))
            .collect())
    total_pos = sum(r["pos"] for r in rows) or 1
    total_neg = sum(r["n"] - r["pos"] for r in rows) or 1
    total = total_pos + total_neg
    base_rate = total_pos / total
    stats = []
    for r in rows:
        n, pos = r["n"], r["pos"]
        neg = n - pos
        rate = pos / n if n else 0.0
        p_pos = (pos + 0.5) / total_pos
        p_neg = (neg + 0.5) / total_neg
        stats.append({
            "group": r["grp"], "n": n, "pos": pos, "neg": neg,
            "target_rate": rate,
            "lift": rate / base_rate if base_rate else 0.0,
            "iv": (p_pos - p_neg) * math.log(p_pos / p_neg),
        })
    return stats


def generate_candidate_rules(
    df: DataFrame, target_column: str, feature_columns: List[str],
    categorical_columns: List[str], num_bins: int, min_support: int,
    min_lift: float,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """STEP 2a: profile every feature and emit candidate rules.

    Numeric features: quantile-bin the values, score each bin, and emit
    threshold rules (>= top edges, < bottom edges) plus high-risk band
    rules. Categorical features: score each value, emit one rule per
    high-lift value plus one combined IN (...) rule. Returns the
    candidates AND the per-feature profiling table (for the risk report).
    """
    candidates: List[Dict[str, Any]] = []
    profile: List[Dict[str, Any]] = []

    for feature in feature_columns:
        if feature in categorical_columns:
            stats = _bin_stats(df, col(feature).cast("string"), target_column)
            iv_total = sum(s["iv"] for s in stats)
            profile.append({"feature": feature, "type": "categorical",
                            "iv": iv_total})
            high = [s for s in stats
                    if s["lift"] >= min_lift and s["n"] >= min_support]
            for s in high:
                val = str(s["group"]).replace("'", "\\'")
                candidates.append({
                    "feature": feature,
                    "condition": f"`{feature}` = '{val}'",
                    "profile_lift": s["lift"], "profile_iv": s["iv"]})
            if len(high) > 1:  # combined rule often beats singles on FPR
                vals = ", ".join(
                    f"'{str(s['group']).replace(chr(39), chr(92) + chr(39))}'"
                    for s in high)
                candidates.append({
                    "feature": feature,
                    "condition": f"`{feature}` IN ({vals})",
                    "profile_lift": max(s["lift"] for s in high),
                    "profile_iv": sum(s["iv"] for s in high)})
            print(f"  [profile] {feature} (categorical): IV={iv_total:.3f}, "
                  f"{len(high)} high-lift values")
        else:
            edges = df.approxQuantile(
                feature, [i / num_bins for i in range(1, num_bins)], 0.01)
            edges = sorted(set(float(e) for e in edges))
            if not edges:
                continue
            bucket = F.lit(0)
            for e in edges:
                bucket = bucket + when(col(feature) >= e, 1).otherwise(0)
            stats = _bin_stats(df, bucket, target_column)
            iv_total = sum(s["iv"] for s in stats)
            profile.append({"feature": feature, "type": "numeric",
                            "iv": iv_total})
            print(f"  [profile] {feature} (numeric): IV={iv_total:.3f}, "
                  f"edges={[round(e, 1) for e in edges]}")
            for e in edges:
                candidates.append({
                    "feature": feature,
                    "condition": f"`{feature}` >= {e}",
                    "profile_lift": 0.0, "profile_iv": iv_total})
                candidates.append({
                    "feature": feature,
                    "condition": f"`{feature}` < {e}",
                    "profile_lift": 0.0, "profile_iv": iv_total})
            bounds = [float("-inf")] + edges + [float("inf")]
            for s in stats:
                if s["lift"] >= min_lift and s["n"] >= min_support:
                    lo, hi = bounds[s["group"]], bounds[s["group"] + 1]
                    parts = []
                    if lo != float("-inf"):
                        parts.append(f"`{feature}` >= {lo}")
                    if hi != float("inf"):
                        parts.append(f"`{feature}` < {hi}")
                    if parts:
                        candidates.append({
                            "feature": feature,
                            "condition": " AND ".join(parts),
                            "profile_lift": s["lift"], "profile_iv": s["iv"]})
    profile.sort(key=lambda p: p["iv"], reverse=True)
    print(f"[STEP 2] {len(candidates)} candidate rules generated")
    return candidates, profile


def evaluate_candidates(
    df: DataFrame, candidates: List[Dict[str, Any]], target: str,
    total_pos: int, total_neg: int,
) -> List[Dict[str, Any]]:
    """Score every candidate on a population in ONE aggregation pass."""
    if not candidates:
        return []
    aggs = []
    for i, c in enumerate(candidates):
        cond = expr(c["condition"])
        aggs.append(F.sum(when(cond & (col(target) == 1), 1)
                          .otherwise(0)).alias(f"tp_{i}"))
        aggs.append(F.sum(when(cond & (col(target) == 0), 1)
                          .otherwise(0)).alias(f"fp_{i}"))
    row = df.agg(*aggs).collect()[0]
    scored = []
    for i, c in enumerate(candidates):
        tp, fp = int(row[f"tp_{i}"] or 0), int(row[f"fp_{i}"] or 0)
        m = metrics_from_counts(tp, fp, total_neg - fp, total_pos - tp)
        scored.append({**c, "tp": tp, "fp": fp,
                       "support": tp + fp,
                       **{k: m[k] for k in
                          ("precision", "recall", "fpr", "f1", "lift")}})
    return scored


def greedy_rule_selection(
    train: DataFrame, candidates: List[Dict[str, Any]], target_column: str,
    min_support: int, min_lift: float, max_fpr: float, max_rules: int,
    target_capture_goal: float,
) -> List[Dict[str, Any]]:
    """STEP 2b: greedily build the rule set under the FPR budget.

    Each round scores the remaining candidates on the rows NOT yet
    covered, and takes the best-F1 rule whose addition keeps the
    cumulative false positive rate within max_fpr. Every rule must 'pay
    for' its false positives - the direct implementation of 'capture
    most of the fraud with low FPR'.
    """
    totals = train.agg(
        F.sum(when(col(target_column) == 1, 1).otherwise(0)).alias("pos"),
        F.sum(when(col(target_column) == 0, 1).otherwise(0)).alias("neg"),
    ).collect()[0]
    total_pos, total_neg = int(totals["pos"]), int(totals["neg"])
    print(f"[STEP 2] train: {total_pos} fraud / {total_neg} good "
          f"(base fraud rate {total_pos / (total_pos + total_neg):.4f})")

    selected: List[Dict[str, Any]] = []
    remaining = list(candidates)
    cum_tp = cum_fp = 0
    uncovered = train

    while remaining and len(selected) < max_rules:
        scored = evaluate_candidates(uncovered, remaining, target_column,
                                     total_pos, total_neg)
        eligible = [s for s in scored
                    if s["support"] >= min_support
                    and s["tp"] > 0 and s["lift"] >= min_lift]
        if not eligible:
            break
        eligible.sort(key=lambda s: (s["f1"], s["precision"]), reverse=True)
        picked = None
        for cand in eligible:
            if (cum_fp + cand["fp"]) / total_neg <= max_fpr:
                picked = cand
                break
        if picked is None:
            print("  [greedy] FPR budget reached - no rule fits, stopping")
            break
        picked = {**picked, "rule_id": f"R{len(selected) + 1}"}
        selected.append(picked)
        cum_tp += picked["tp"]
        cum_fp += picked["fp"]
        capture = cum_tp / total_pos
        print(f"  [greedy] + {picked['rule_id']}: {picked['condition']} "
              f"(+{picked['tp']} fraud, +{picked['fp']} FP; cumulative "
              f"capture {capture:.3f}, FPR {cum_fp / total_neg:.4f})")
        remaining = [c for c in remaining
                     if c["condition"] != picked["condition"]]
        covered = " OR ".join(f"({r['condition']})" for r in selected)
        uncovered = train.filter(f"NOT ({covered})")
        if capture >= target_capture_goal:
            print(f"  [greedy] capture goal {target_capture_goal} reached")
            break
    return selected


def train_ml_benchmark(
    train: DataFrame, oot: DataFrame, target_column: str,
    feature_columns: List[str], categorical_columns: List[str], seed: int,
) -> Dict[str, float]:
    """ML benchmark: gradient-boosted trees as the accuracy 'ceiling'.

    Trained on the training window and evaluated on the OOT window, so
    the benchmark and the rule set face the same honest test.
    """
    from pyspark.ml import Pipeline
    from pyspark.ml.classification import GBTClassifier
    from pyspark.ml.evaluation import BinaryClassificationEvaluator
    from pyspark.ml.feature import (StringIndexer, OneHotEncoder,
                                    VectorAssembler)

    stages, feature_cols = [], []
    for f in feature_columns:
        if f in categorical_columns:
            idx, oh = f"{f}_idx", f"{f}_oh"
            stages += [StringIndexer(inputCol=f, outputCol=idx,
                                     handleInvalid="keep"),
                       OneHotEncoder(inputCol=idx, outputCol=oh)]
            feature_cols.append(oh)
        else:
            feature_cols.append(f)
    stages.append(VectorAssembler(inputCols=feature_cols,
                                  outputCol="features", handleInvalid="keep"))
    stages.append(GBTClassifier(labelCol=target_column,
                                featuresCol="features",
                                maxIter=50, maxDepth=4, seed=seed))
    model = Pipeline(stages=stages).fit(train)
    preds = model.transform(oot)
    ev = BinaryClassificationEvaluator(labelCol=target_column,
                                       rawPredictionCol="rawPrediction")
    return {
        "ml_auc_roc": ev.evaluate(preds, {ev.metricName: "areaUnderROC"}),
        "ml_auc_pr": ev.evaluate(preds, {ev.metricName: "areaUnderPR"}),
    }


# ===========================================================================
# STEP 3 - DECISION TIERS + TIERED APPLICATION + PERFORMANCE (pure pandas
# core: the hit matrix is one boolean column per rule, so every number
# below is computed identically for train, OOT and live monitoring)
# ===========================================================================
def assign_rule_tier(fraud_rate: float, deny_fraud_rate: float,
                     review_fraud_rate: float) -> str:
    """PURE: tier a rule by its fraud rate (share of hits that are fraud).

    >= deny threshold   -> 'DENY'   (high risk: decline outright)
    >= review threshold -> 'REVIEW' (medium risk: manual review / step-up)
    below               -> 'NONE'   (too weak to act on: not deployed)
    """
    if fraud_rate >= deny_fraud_rate:
        return "DENY"
    if fraud_rate >= review_fraud_rate:
        return "REVIEW"
    return "NONE"


def assign_tiers(rules: List[Dict[str, Any]], deny_fraud_rate: float,
                 review_fraud_rate: float) -> List[Dict[str, Any]]:
    """Tier every selected rule by its TRAINING fraud rate (precision).

    Tiering uses training numbers only - the tier is part of the strategy
    being validated, so OOT must never influence it.
    """
    for r in rules:
        r["tier"] = assign_rule_tier(r["precision"], deny_fraud_rate,
                                     review_fraud_rate)
    return rules


def build_hit_matrix(df: DataFrame, rules: List[Dict[str, Any]],
                     target_column: str,
                     segment_column: Optional[str] = None) -> pd.DataFrame:
    """Spark -> pandas: one boolean column per deployed rule + the target.

    Only hit booleans are collected (never the raw features), one column
    per rule, so this stays light even on large application volumes.
    Rules tiered 'NONE' are excluded - they are not part of the strategy.
    """
    deployed = [r for r in rules if r.get("tier") in ("DENY", "REVIEW")]
    cols = [col(target_column).alias("target")]
    if segment_column:
        cols.append(col(segment_column).cast("string").alias("segment"))
    for r in deployed:
        cols.append(when(expr(r["condition"]), 1).otherwise(0)
                    .alias(f"hit_{r['rule_id']}"))
    pdf = df.select(*cols).toPandas()
    pdf["target"] = pdf["target"].astype(int)
    return pdf


def compute_decision_metrics(hits: pd.DataFrame,
                             rules: List[Dict[str, Any]]) -> Dict[str, Any]:
    """PURE: per-rule + overall strategy metrics from a hit matrix.

    Decision precedence: DENY beats REVIEW beats APPROVE. Per rule:
    hits, fraud captured, fraud capture rate (share of ALL fraud),
    fraud rate (share of the rule's hits that are fraud), FPR
    contribution (share of ALL good applicants the rule hits), and
    INCREMENTAL capture/friction in decision order (deny rules first,
    then review, each by descending fraud rate) - what the rule adds
    after the rules ahead of it have already fired.

    Overall: approval / decline / in-review rates, total fraud capture,
    flagged-population FPR, fraud rate inside approvals (residual risk),
    and the flagged-vs-not confusion measures.
    """
    deployed = [r for r in rules if r.get("tier") in ("DENY", "REVIEW")]
    total = len(hits)
    total_fraud = int(hits["target"].sum())
    total_good = total - total_fraud

    hit_cols = {r["rule_id"]: hits[f"hit_{r['rule_id']}"] == 1
                for r in deployed}
    deny_hit = pd.Series(False, index=hits.index)
    review_hit = pd.Series(False, index=hits.index)
    for r in deployed:
        if r["tier"] == "DENY":
            deny_hit |= hit_cols[r["rule_id"]]
        else:
            review_hit |= hit_cols[r["rule_id"]]
    review_only = review_hit & ~deny_hit
    decision = pd.Series("APPROVE", index=hits.index)
    decision[review_only] = "REVIEW"
    decision[deny_hit] = "DENY"

    # --- per-rule metrics, incremental in decision order ---
    order = sorted(deployed,
                   key=lambda r: (0 if r["tier"] == "DENY" else 1,
                                  -r["precision"]))
    covered_fraud = pd.Series(False, index=hits.index)
    covered_good = pd.Series(False, index=hits.index)
    covered_any = pd.Series(False, index=hits.index)
    per_rule = []
    for r in order:
        h = hit_cols[r["rule_id"]]
        fraud_hit = h & (hits["target"] == 1)
        good_hit = h & (hits["target"] == 0)
        # Applications whose FINAL decision this rule is responsible
        # for: hit by this rule and by no earlier rule in decision
        # order. Summed over a tier, these shares reproduce the
        # strategy's decline rate (DENY rules) and in-review rate
        # (REVIEW rules) exactly.
        incremental_hits = int((h & ~covered_any).sum())
        decision_contribution = incremental_hits / total if total else 0.0
        per_rule.append({
            "rule_id": r["rule_id"], "condition": r["condition"],
            "tier": r["tier"],
            "hits": int(h.sum()),
            "hit_rate": float(h.mean()) if total else 0.0,
            "fraud_captured": int(fraud_hit.sum()),
            "fraud_capture_rate": (int(fraud_hit.sum()) / total_fraud
                                   if total_fraud else 0.0),
            "fraud_rate": (int(fraud_hit.sum()) / int(h.sum())
                           if h.sum() else 0.0),
            "fpr": (int(good_hit.sum()) / total_good
                    if total_good else 0.0),
            "incremental_capture": (
                int((fraud_hit & ~covered_fraud).sum()) / total_fraud
                if total_fraud else 0.0),
            "incremental_good_hit": int((good_hit & ~covered_good).sum()),
            "decline_contribution": (decision_contribution
                                     if r["tier"] == "DENY" else 0.0),
            "review_contribution": (decision_contribution
                                    if r["tier"] == "REVIEW" else 0.0),
        })
        covered_fraud |= fraud_hit
        covered_good |= good_hit
        covered_any |= h

    # --- overall strategy metrics ---
    fraud = hits["target"] == 1
    denied = decision == "DENY"
    reviewed = decision == "REVIEW"
    approved = decision == "APPROVE"
    tp = int((fraud & (denied | reviewed)).sum())   # fraud stopped/reviewed
    fp = int((~fraud & (denied | reviewed)).sum())  # good flagged
    fn = int((fraud & approved).sum())              # fraud approved
    tn = int((~fraud & approved).sum())             # good approved
    m = metrics_from_counts(tp, fp, tn, fn)
    strategy = {
        "total": total, "total_fraud": total_fraud,
        "base_fraud_rate": total_fraud / total if total else 0.0,
        "approval_rate": float(approved.mean()) if total else 0.0,
        "decline_rate": float(denied.mean()) if total else 0.0,
        "review_rate": float(reviewed.mean()) if total else 0.0,
        "fraud_capture_rate": tp / total_fraud if total_fraud else 0.0,
        "deny_capture_rate": (int((fraud & denied).sum()) / total_fraud
                              if total_fraud else 0.0),
        "fpr": m["fpr"],
        "decline_fpr": (int((~fraud & denied).sum()) / total_good
                        if total_good else 0.0),
        "approved_fraud_rate": (fn / int(approved.sum())
                                if approved.sum() else 0.0),
        "precision_flagged": m["precision"], "f1": m["f1"], "mcc": m["mcc"],
        "tp": tp, "fp": fp, "tn": tn, "fn": fn,
    }
    return {"per_rule": per_rule, "strategy": strategy,
            "decisions": decision}


def segment_metrics(hits: pd.DataFrame, rules: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """PURE: approval / decline / review rates per segment value.

    A fairness/consistency check for the risk report: no applicant
    segment should be declined or reviewed at a wildly different rate
    without a fraud-rate reason.
    """
    if "segment" not in hits.columns:
        return []
    out = []
    full = compute_decision_metrics(hits, rules)
    decisions = full["decisions"]
    for seg, idx in hits.groupby("segment").groups.items():
        sub_dec = decisions.loc[idx]
        sub_target = hits.loc[idx, "target"]
        out.append({
            "segment": str(seg), "n": int(len(idx)),
            "fraud_rate": float(sub_target.mean()) if len(idx) else 0.0,
            "approval_rate": float((sub_dec == "APPROVE").mean()),
            "decline_rate": float((sub_dec == "DENY").mean()),
            "review_rate": float((sub_dec == "REVIEW").mean()),
        })
    return sorted(out, key=lambda s: -s["n"])


def flag_degradation(train_metrics: Dict[str, Any],
                     oot_metrics: Dict[str, Any],
                     capture_drop_tolerance: float = 0.5,
                     fraud_rate_drop_tolerance: float = 0.5) -> List[str]:
    """PURE: flag rules whose OOT performance degrades vs training.

    A rule is flagged when its OOT fraud capture falls by more than the
    tolerance (relative), or its OOT fraud rate falls below the same
    relative share of its training fraud rate - the signature of a
    pattern fraudsters have abandoned or a feature that stopped working.
    """
    flags = []
    train_by_id = {r["rule_id"]: r for r in train_metrics["per_rule"]}
    for oot_rule in oot_metrics["per_rule"]:
        tr = train_by_id.get(oot_rule["rule_id"])
        if tr is None:
            continue
        if (tr["fraud_capture_rate"] > 0 and
                oot_rule["fraud_capture_rate"] <
                tr["fraud_capture_rate"] * (1 - capture_drop_tolerance)):
            flags.append(
                f"{oot_rule['rule_id']} ({oot_rule['tier']}): OOT fraud "
                f"capture {oot_rule['fraud_capture_rate']:.3f} vs train "
                f"{tr['fraud_capture_rate']:.3f} - capture degraded")
        if (tr["fraud_rate"] > 0 and
                oot_rule["fraud_rate"] <
                tr["fraud_rate"] * (1 - fraud_rate_drop_tolerance)):
            flags.append(
                f"{oot_rule['rule_id']} ({oot_rule['tier']}): OOT fraud "
                f"rate {oot_rule['fraud_rate']:.3f} vs train "
                f"{tr['fraud_rate']:.3f} - rule precision degraded")
    return flags


# ===========================================================================
# STEP 4 - MODEL RISK ANALYSIS REPORT (Markdown, for governance tracking)
# ===========================================================================
def _pct(x: float) -> str:
    return f"{x * 100:.2f}%"


def build_model_risk_report(
    windows: Dict[str, Any], profile: List[Dict[str, Any]],
    rules: List[Dict[str, Any]], train_metrics: Dict[str, Any],
    oot_metrics: Dict[str, Any], benchmark: Dict[str, float],
    degradation_flags: List[str], segments: List[Dict[str, Any]],
    deny_fraud_rate: float, review_fraud_rate: float, max_fpr: float,
    timeframes: Optional[Dict[str, str]] = None,
) -> str:
    """PURE: assemble the model-risk analysis report as Markdown.

    Everything governance needs to track this rule set as a model:
    objective, data windows with the split proof, feature profiling, the
    rule table with tier rationale, train vs OOT performance, the ML
    benchmark comparison, segment checks, limitations, and the
    monitoring plan. Numbers come from the computed metrics - the report
    formats them, it never invents them.
    """
    ts, os_ = train_metrics["strategy"], oot_metrics["strategy"]
    n_deny = sum(1 for r in rules if r.get("tier") == "DENY")
    n_review = sum(1 for r in rules if r.get("tier") == "REVIEW")
    lines = [
        "# Model Risk Analysis Report — Account Opening Fraud Rule Set",
        "",
        "## Executive summary (for analytics leaders)",
        f"On out-of-time data ({windows['oot_start']} to "
        f"{windows['oot_end']}), the rule set **approves "
        f"{_pct(os_['approval_rate'])}** of account-opening applications "
        f"outright, **declines {_pct(os_['decline_rate'])}** and routes "
        f"**{_pct(os_['review_rate'])} to review**, while capturing "
        f"**{_pct(os_['fraud_capture_rate'])} of all fraud**. The "
        f"trade-off: {_pct(os_['decline_fpr'])} of good applicants are "
        f"declined, and residual fraud inside approvals runs at "
        f"{_pct(os_['approved_fraud_rate'])}. The strategy uses "
        f"{n_deny} deny rules and {n_review} review rules. "
        + ("⚠️ Degradation flags were raised on OOT — see Section 5."
           if degradation_flags else
           "No rule degraded materially on OOT."),
        "",
        "## 1. Objective and scope",
        "Rule-based fraud decisioning for account originations (account "
        "opening). Strategy: HIGH risk → DENY, MEDIUM risk → REVIEW "
        "(manual review / step-up verification), LOW risk → APPROVE. "
        f"Design goal: maximize fraud capture subject to a hard flagged-"
        f"population FPR budget of {_pct(max_fpr)}, keeping approval rate "
        "high and decline / in-review rates low.",
        "",
        "## 2. Data and time windows",
        f"- Training window: {windows['train_start']} to {windows['train_end']}",
        f"- Out-of-time (OOT) window: {windows['oot_start']} to {windows['oot_end']}",
        *([f"- Inputs were segmented from a single historical dataset "
           f"by timeframe: training [{timeframes['train_start']}, "
           f"{timeframes['train_end']}), OOT [{timeframes['oot_start']}, "
           f"{timeframes['oot_end']})."] if timeframes else []),
        "- The OOT window starts strictly after the training window ends "
        "(asserted in code); rules were developed on training data only "
        "and validated untouched on OOT.",
        f"- Training applications: {ts['total']} (fraud rate "
        f"{_pct(ts['base_fraud_rate'])}); OOT applications: {os_['total']} "
        f"(fraud rate {_pct(os_['base_fraud_rate'])}).",
        "",
        "## 3. Feature profiling (training, ranked by Information Value)",
        "| Feature | Type | IV |",
        "|---|---|---|",
    ]
    for p in profile:
        lines.append(f"| {p['feature']} | {p['type']} | {p['iv']:.3f} |")
    lines += [
        "",
        "## 4. Final rule set and decision tiers",
        f"Tier thresholds (rule fraud rate): DENY ≥ {_pct(deny_fraud_rate)}, "
        f"REVIEW ≥ {_pct(review_fraud_rate)}, below → not deployed.",
        "| Rule | Condition | Tier | Train fraud rate | Train capture | Train FPR | Decline contrib. | Review contrib. | OOT fraud rate | OOT capture |",
        "|---|---|---|---|---|---|---|---|---|---|",
    ]
    train_by_id = {r["rule_id"]: r for r in train_metrics["per_rule"]}
    oot_by_id = {r["rule_id"]: r for r in oot_metrics["per_rule"]}
    for r in rules:
        tr = train_by_id.get(r["rule_id"], {})
        oo = oot_by_id.get(r["rule_id"], {})
        lines.append(
            f"| {r['rule_id']} | `{r['condition']}` | {r.get('tier', 'NONE')} "
            f"| {_pct(tr.get('fraud_rate', 0))} "
            f"| {_pct(tr.get('fraud_capture_rate', 0))} "
            f"| {_pct(tr.get('fpr', 0))} "
            f"| {_pct(tr.get('decline_contribution', 0))} "
            f"| {_pct(tr.get('review_contribution', 0))} "
            f"| {_pct(oo.get('fraud_rate', 0))} "
            f"| {_pct(oo.get('fraud_capture_rate', 0))} |")
    lines += [
        "",
        "## 5. Strategy performance — training vs OOT",
        "| Metric | Training | OOT |",
        "|---|---|---|",
        f"| Approval rate | {_pct(ts['approval_rate'])} | {_pct(os_['approval_rate'])} |",
        f"| Decline rate | {_pct(ts['decline_rate'])} | {_pct(os_['decline_rate'])} |",
        f"| In-review rate | {_pct(ts['review_rate'])} | {_pct(os_['review_rate'])} |",
        f"| Fraud capture rate (deny + review) | {_pct(ts['fraud_capture_rate'])} | {_pct(os_['fraud_capture_rate'])} |",
        f"| Fraud capture by DENY alone | {_pct(ts['deny_capture_rate'])} | {_pct(os_['deny_capture_rate'])} |",
        f"| False positive rate (flagged) | {_pct(ts['fpr'])} | {_pct(os_['fpr'])} |",
        f"| Decline-only FPR (good applicants denied) | {_pct(ts['decline_fpr'])} | {_pct(os_['decline_fpr'])} |",
        f"| Fraud rate inside approvals (residual risk) | {_pct(ts['approved_fraud_rate'])} | {_pct(os_['approved_fraud_rate'])} |",
        f"| Precision of flagged population | {_pct(ts['precision_flagged'])} | {_pct(os_['precision_flagged'])} |",
        f"| F1 / MCC (flagged vs not) | {ts['f1']:.3f} / {ts['mcc']:.3f} | {os_['f1']:.3f} / {os_['mcc']:.3f} |",
        "",
        "OOT degradation flags:",
    ]
    if degradation_flags:
        lines += [f"- ⚠️ {f}" for f in degradation_flags]
    else:
        lines.append("- None — all rules held their training performance on OOT within tolerance.")
    lines += [
        "",
        "## 6. ML benchmark comparison",
        f"A GBT model trained on the same training window scores AUC-ROC "
        f"{benchmark['ml_auc_roc']:.3f} / AUC-PR {benchmark['ml_auc_pr']:.3f} "
        "on OOT. The rule set is the deployed strategy (interpretable and "
        "auditable per decision); the benchmark quantifies the accuracy "
        "ceiling the transparent rules trade against explainability.",
        "",
        "## 7. Segment check (OOT)",
        "| Segment | Applications | Fraud rate | Approval | Decline | Review |",
        "|---|---|---|---|---|---|",
    ]
    for s in segments:
        lines.append(
            f"| {s['segment']} | {s['n']} | {_pct(s['fraud_rate'])} "
            f"| {_pct(s['approval_rate'])} | {_pct(s['decline_rate'])} "
            f"| {_pct(s['review_rate'])} |")
    lines += [
        "",
        "## 8. Limitations and assumptions",
        "- Fraud labels are assumed mature in both windows; immature labels "
        "understate fraud rates and capture.",
        "- Rules are univariate thresholds / bands plus categorical values "
        "by design (interpretability); interactions are only captured "
        "where two rules jointly fire.",
        "- Performance is valid for the observed application mix; channel, "
        "product or geography changes require revalidation.",
        "- Rules were syntax-validated and unit-tested on synthetic data; "
        "smoke-test on the target cluster before production use.",
        "",
        "## 9. Post-deployment monitoring plan",
        "- Recompute per-rule and overall metrics on each production period "
        "with monitor_rule_performance() and compare against the OOT "
        "baseline.",
        "- Alert when: decline or in-review rate rises beyond threshold "
        "above baseline (customer friction), the fraud rate inside "
        "approvals breaches its multiplier limit (fraud leakage), a DENY "
        "rule's fraud rate falls below the deny tier floor (rule decay), "
        "or any deployed rule stops firing (possible data issue).",
        "- Retire or retune flagged rules; full redevelopment on a fresh "
        "training window when multiple rules degrade together.",
        "",
        "## 10. Residual risk summary",
        f"On OOT, the strategy approves {_pct(os_['approval_rate'])} of "
        f"applications outright, declines {_pct(os_['decline_rate'])}, and "
        f"routes {_pct(os_['review_rate'])} to review, while capturing "
        f"{_pct(os_['fraud_capture_rate'])} of fraud. Residual fraud inside "
        f"approvals runs at {_pct(os_['approved_fraud_rate'])} of approved "
        "applications.",
        "",
    ]
    return "\n".join(lines)


# ===========================================================================
# POST-DEPLOYMENT MONITORING
# ===========================================================================
def compare_monitoring(current: Dict[str, Any], baseline: Dict[str, Any],
                       deny_fraud_rate: float,
                       alert_decline_rate_rise: float,
                       alert_review_rate_rise: float,
                       alert_approved_fraud_multiplier: float) -> List[str]:
    """PURE: compare live metrics against the OOT baseline; return alerts.

    The two failure modes this guards against, in plain terms:
      * friction creep - the rules start DECLINING / REVIEWING too many
        good applicants (decline or review rate climbs above baseline);
      * fraud leakage - fraud starts getting APPROVED (fraud rate inside
        approvals climbs), or a DENY rule decays until it no longer
        deserves its tier.
    """
    alerts = []
    cs, bs = current["strategy"], baseline["strategy"]
    if cs["decline_rate"] - bs["decline_rate"] > alert_decline_rate_rise:
        alerts.append(
            f"DECLINE RATE RISING: {_pct(cs['decline_rate'])} vs baseline "
            f"{_pct(bs['decline_rate'])} - rules may be declining too many "
            "good applicants")
    if cs["review_rate"] - bs["review_rate"] > alert_review_rate_rise:
        alerts.append(
            f"REVIEW RATE RISING: {_pct(cs['review_rate'])} vs baseline "
            f"{_pct(bs['review_rate'])} - manual review load / friction "
            "is growing")
    if (cs["approved_fraud_rate"] >
            bs["approved_fraud_rate"] * alert_approved_fraud_multiplier
            and cs["approved_fraud_rate"] - bs["approved_fraud_rate"] > 0.001):
        alerts.append(
            f"FRAUD LEAKAGE: fraud rate inside approvals "
            f"{_pct(cs['approved_fraud_rate'])} vs baseline "
            f"{_pct(bs['approved_fraud_rate'])} - fraudulent applicants "
            "are being approved")
    for r in current["per_rule"]:
        if r["hits"] == 0:
            alerts.append(
                f"{r['rule_id']} ({r['tier']}): rule stopped firing - "
                "check the upstream data feed for its feature")
        elif r["tier"] == "DENY" and r["fraud_rate"] < deny_fraud_rate:
            alerts.append(
                f"{r['rule_id']} (DENY): live fraud rate "
                f"{_pct(r['fraud_rate'])} fell below the deny tier floor "
                f"{_pct(deny_fraud_rate)} - retune or demote this rule")
    return alerts


def monitor_rule_performance(
    spark: SparkSession, production_source: Dict[str, Any],
    rules: List[Dict[str, Any]], target_column: str,
    baseline_metrics: Dict[str, Any], deny_fraud_rate: float,
    alert_decline_rate_rise: float = 0.02,
    alert_review_rate_rise: float = 0.03,
    alert_approved_fraud_multiplier: float = 1.5,
    segment_column: Optional[str] = None,
) -> Dict[str, Any]:
    """MONITOR: score one live production period against the baseline.

    production_source is read with the same pull logic as training/OOT.
    NOTE on labels: fraud outcomes mature with a lag, so run this on
    periods whose labels have matured (or accept that fraud metrics for
    the freshest period are provisional - decision rates are exact from
    day one). Prints the comparison and every alert; returns both.
    """
    prod = read_source(spark, production_source, "production")
    hits = build_hit_matrix(prod, rules, target_column, segment_column)
    current = compute_decision_metrics(hits, rules)
    alerts = compare_monitoring(current, baseline_metrics, deny_fraud_rate,
                                alert_decline_rate_rise,
                                alert_review_rate_rise,
                                alert_approved_fraud_multiplier)
    cs, bs = current["strategy"], baseline_metrics["strategy"]
    print("\n================ RULE MONITORING vs OOT BASELINE ================")
    for label, key in (("approval rate", "approval_rate"),
                       ("decline rate", "decline_rate"),
                       ("in-review rate", "review_rate"),
                       ("fraud capture", "fraud_capture_rate"),
                       ("fraud rate in approvals", "approved_fraud_rate")):
        print(f"  {label:<26} live {_pct(cs[key])}  baseline {_pct(bs[key])}")
    if alerts:
        print("  ALERTS:")
        for a in alerts:
            print(f"    ⚠️ {a}")
    else:
        print("  No alerts - strategy is behaving within baseline bounds.")
    print("=================================================================")
    return {"current": current, "alerts": alerts}


# ===========================================================================
# ORCHESTRATOR + MAIN
# ===========================================================================
def develop_account_opening_rule_set(
    spark: SparkSession, train_df: DataFrame, oot_df: DataFrame,
    target_column: str, application_date_column: str,
    feature_columns: List[str], categorical_columns: List[str],
    segment_column: Optional[str] = None,
    num_bins: int = 10, min_support: int = 200, min_lift: float = 3.0,
    max_fpr: float = 0.02, max_rules: int = 15,
    target_capture_goal: float = 0.80, seed: int = 42,
    deny_fraud_rate: float = 0.20, review_fraud_rate: float = 0.03,
) -> Dict[str, Any]:
    """Full development flow with every input explicit.

    Step 1 time-split assertion -> Step 2 mining on training -> tiering ->
    Step 3 train + OOT performance -> GBT benchmark -> degradation flags.
    Returns everything the model-risk report (Step 4) needs.
    """
    windows = check_time_split(train_df, oot_df, application_date_column)

    candidates, profile = generate_candidate_rules(
        train_df, target_column, feature_columns, categorical_columns,
        num_bins, min_support, min_lift)
    rules = greedy_rule_selection(
        train_df, candidates, target_column, min_support, min_lift,
        max_fpr, max_rules, target_capture_goal)
    rules = assign_tiers(rules, deny_fraud_rate, review_fraud_rate)
    for r in rules:
        print(f"  [tier] {r['rule_id']}: {r['condition']} -> {r['tier']} "
              f"(train fraud rate {r['precision']:.3f})")

    train_hits = build_hit_matrix(train_df, rules, target_column,
                                  segment_column)
    oot_hits = build_hit_matrix(oot_df, rules, target_column,
                                segment_column)
    train_metrics = compute_decision_metrics(train_hits, rules)
    oot_metrics = compute_decision_metrics(oot_hits, rules)
    flags = flag_degradation(train_metrics, oot_metrics)
    segments = segment_metrics(oot_hits, rules)
    benchmark = train_ml_benchmark(train_df, oot_df, target_column,
                                   feature_columns, categorical_columns, seed)
    print(f"[STEP 3] OOT: approval {_pct(oot_metrics['strategy']['approval_rate'])}, "
          f"decline {_pct(oot_metrics['strategy']['decline_rate'])}, "
          f"review {_pct(oot_metrics['strategy']['review_rate'])}, "
          f"fraud capture {_pct(oot_metrics['strategy']['fraud_capture_rate'])}; "
          f"GBT benchmark AUC-ROC {benchmark['ml_auc_roc']:.3f}")
    return {"windows": windows, "profile": profile, "rules": rules,
            "train_metrics": train_metrics, "oot_metrics": oot_metrics,
            "degradation_flags": flags, "segments": segments,
            "benchmark": benchmark}


def _print_strategy(metrics: Dict[str, Any], label: str) -> None:
    s = metrics["strategy"]
    print(f"\n================ STRATEGY PERFORMANCE ({label}) ================")
    print(f"  applications            : {s['total']} "
          f"(fraud rate {_pct(s['base_fraud_rate'])})")
    print(f"  APPROVAL rate           : {_pct(s['approval_rate'])}")
    print(f"  DECLINE rate            : {_pct(s['decline_rate'])}")
    print(f"  IN-REVIEW rate          : {_pct(s['review_rate'])}")
    print(f"  fraud capture (D+R)     : {_pct(s['fraud_capture_rate'])}")
    print(f"  fraud capture (DENY)    : {_pct(s['deny_capture_rate'])}")
    print(f"  FPR (flagged)           : {_pct(s['fpr'])}")
    print(f"  FPR (declines only)     : {_pct(s['decline_fpr'])}")
    print(f"  fraud rate in approvals : {_pct(s['approved_fraud_rate'])}")
    print("  per rule (decision order):")
    for r in metrics["per_rule"]:
        print(f"    {r['rule_id']} [{r['tier']:<6}] {r['condition']}")
        print(f"        hits {r['hits']} | fraud rate {_pct(r['fraud_rate'])} "
              f"| capture {_pct(r['fraud_capture_rate'])} "
              f"(incremental {_pct(r['incremental_capture'])}) "
              f"| FPR {_pct(r['fpr'])} "
              f"| decline contrib {_pct(r['decline_contribution'])} "
              f"| review contrib {_pct(r['review_contribution'])}")
    print("===============================================================")


def main() -> None:
    """Full flow: load -> validate split -> develop -> report -> monitor."""
    spark = get_spark()
    cfg = CONFIG

    timeframes = None
    if os.environ.get("DEMO_MODE") == "1":
        # Demo exercises the single-source path: one historical frame,
        # segmented into training / OOT purely by timeframe.
        print("[main] DEMO_MODE - synthetic historical data, segmented "
              "by timeframe")
        history = make_demo_history(spark, cfg["seed"])
        train_df, oot_df = segment_train_oot(
            history, cfg["application_date_column"], cfg["train_start"],
            cfg["train_end"], cfg["oot_start"], cfg["oot_end"])
        timeframes = {"train_start": cfg["train_start"],
                      "train_end": cfg["train_end"],
                      "oot_start": cfg["oot_start"],
                      "oot_end": cfg["oot_end"]}
    elif cfg["historical_source"]:
        history = read_source(spark, cfg["historical_source"], "historical")
        train_df, oot_df = segment_train_oot(
            history, cfg["application_date_column"], cfg["train_start"],
            cfg["train_end"], cfg["oot_start"], cfg["oot_end"])
        timeframes = {"train_start": cfg["train_start"],
                      "train_end": cfg["train_end"],
                      "oot_start": cfg["oot_start"],
                      "oot_end": cfg["oot_end"]}
    else:
        train_df = read_source(spark, cfg["training_source"], "training")
        oot_df = read_source(spark, cfg["oot_source"], "OOT")

    result = develop_account_opening_rule_set(
        spark, train_df, oot_df,
        target_column=cfg["target_column"],
        application_date_column=cfg["application_date_column"],
        feature_columns=cfg["feature_columns"],
        categorical_columns=cfg["categorical_columns"],
        segment_column=cfg["segment_column"],
        num_bins=cfg["num_bins"], min_support=cfg["min_support"],
        min_lift=cfg["min_lift"], max_fpr=cfg["max_fpr"],
        max_rules=cfg["max_rules"],
        target_capture_goal=cfg["target_capture_goal"], seed=cfg["seed"],
        deny_fraud_rate=cfg["deny_fraud_rate"],
        review_fraud_rate=cfg["review_fraud_rate"])

    _print_strategy(result["train_metrics"], "training")
    _print_strategy(result["oot_metrics"], "OOT")
    for f in result["degradation_flags"]:
        print(f"  ⚠️ degradation: {f}")

    # STEP 4 - model risk report for governance tracking
    report = build_model_risk_report(
        result["windows"], result["profile"], result["rules"],
        result["train_metrics"], result["oot_metrics"],
        result["benchmark"], result["degradation_flags"],
        result["segments"], cfg["deny_fraud_rate"],
        cfg["review_fraud_rate"], cfg["max_fpr"], timeframes=timeframes)
    with open(cfg["report_path"], "w") as fh:
        fh.write(report)
    print(f"\n[STEP 4] model risk report written to {cfg['report_path']}")

    if os.environ.get("DEMO_MODE") == "1":
        # Demonstrate monitoring: treat the OOT window as the first live
        # production period, baselined on training performance.
        monitor_rule_performance(
            spark, {"type": "parquet", "path": _demo_monitor_path(spark, oot_df)},
            result["rules"], cfg["target_column"],
            baseline_metrics=result["train_metrics"],
            deny_fraud_rate=cfg["deny_fraud_rate"],
            alert_decline_rate_rise=cfg["alert_decline_rate_rise"],
            alert_review_rate_rise=cfg["alert_review_rate_rise"],
            alert_approved_fraud_multiplier=cfg["alert_approved_fraud_multiplier"],
            segment_column=cfg["segment_column"])
    spark.stop()


def _demo_monitor_path(spark: SparkSession, oot_df: DataFrame) -> str:
    """Persist the demo OOT window so monitoring reads it like production."""
    path = "/tmp/ao_demo_oot.parquet"
    oot_df.write.mode("overwrite").parquet(path)
    return path


if __name__ == "__main__":
    main()
