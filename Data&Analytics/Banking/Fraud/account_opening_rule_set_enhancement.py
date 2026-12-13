"""
35. Account Opening Rule Set Enhancement: Diagnose, Retune, Retier,
    Remove, Add - Measured Against the Live Baseline
=========================================================================
Azure Data Engineering Product | PySpark + pandas

PURPOSE
-------
Enhance an EXISTING, deployed account-opening fraud rule set (built by
account_opening_rule_set.py, module 34) and improve the performance of
the account origination process: fight fraud with LOW FPR, keep the
APPROVAL RATE higher, and keep the DECLINE and IN-REVIEW rates lower.

The discipline that makes this an enhancement and not a rewrite:

  BASELINE FIRST - the existing rule set is scored as-is on training
  and OOT before anything changes. Every claimed improvement is a
  DELTA against that measured baseline, on OOT. An improvement that
  only appears on training data is overfitting, not an enhancement.

  ONE CHANGE AT A TIME - each proposed change (remove, retune, retier,
  add) is tentatively applied and re-measured; it is accepted only if
  the OOT trade-off improves: more fraud captured within the FPR
  budget, or the same capture with lower decline / in-review friction.
  Rejected changes are logged with the reason.

  VERSIONED - the enhanced rule set is a new version (default v2);
  the prior version's rule list is embedded in the report for
  rollback and audit.

FLOW
----
STEP 1  Load training + OOT (two sources, or one historical source
        segmented by timeframe - reusing module 34's segmentation and
        time-split assertions) and load the EXISTING rule set.
STEP 2  Baseline: score the existing rule set on both windows.
STEP 3  Diagnose every existing rule: capture, fraud rate, FPR,
        decline/review contribution, unique (incremental) capture,
        OOT stability, tier fit.
STEP 4  Enhancement passes, each gated by OOT acceptance:
          a. REMOVE redundant / decayed / negative-value rules.
          b. RETUNE numeric thresholds (sweep on training data).
          c. RETIER rules whose fraud rate no longer matches their tier.
          d. ADD new rules mined from the fraud the current set MISSES
             (residual fraud inside approvals).
STEP 5  Before/after comparison on OOT + change log + enhanced model
        risk report (Model Risk tracking + analytics leaders).
MONITOR The enhanced set is tracked with module 34's
        monitor_rule_performance() against its OOT baseline, with
        special attention to added / retuned rules in early periods.

This module imports its metrics, decisioning and monitoring cores from
account_opening_rule_set.py - keep the two files in the same folder.

Run: spark-submit account_opening_rule_set_enhancement.py
Demo (synthetic data + a deliberately imperfect 'existing' rule set):
     DEMO_MODE=1 spark-submit account_opening_rule_set_enhancement.py
"""

import json
import os
import re
from typing import Any, Dict, List, Optional, Tuple

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.functions import col, expr, when

# Cores reused from the development module (same folder): profiling and
# candidate generation, greedy selection, tiering, hit matrices, the
# decision-metrics engine, degradation flags, monitoring and the GBT
# benchmark. Enhancement logic lives here; measurement lives there, so
# baseline and enhanced numbers are computed identically.
from account_opening_rule_set import (
    assign_rule_tier,
    assign_tiers,
    build_hit_matrix,
    check_time_split,
    compute_decision_metrics,
    evaluate_candidates,
    flag_degradation,
    generate_candidate_rules,
    greedy_rule_selection,
    make_demo_history,
    monitor_rule_performance,
    read_source,
    segment_train_oot,
    _pct,
)

# ---------------------------------------------------------------------------
# CONFIGURATION (defaults; overridable via environment. Every analysis
# function takes its inputs as explicit arguments - main() passes these
# values down.)
# ---------------------------------------------------------------------------
CONFIG = {
    # --- Inputs: data (same conventions as module 34) ---
    "training_source": json.loads(os.environ.get(
        "AO_TRAINING_SOURCE_JSON",
        '{"type": "hive", "table": "risk.account_applications_train"}')),
    "oot_source": json.loads(os.environ.get(
        "AO_OOT_SOURCE_JSON",
        '{"type": "hive", "table": "risk.account_applications_oot"}')),
    "historical_source": json.loads(os.environ.get(
        "AO_HISTORICAL_SOURCE_JSON", "null")),
    "train_start": os.environ.get("AO_TRAIN_START", "2025-01-01"),
    "train_end": os.environ.get("AO_TRAIN_END", "2025-07-01"),
    "oot_start": os.environ.get("AO_OOT_START", "2025-07-01"),
    "oot_end": os.environ.get("AO_OOT_END", "2025-10-01"),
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
    # --- Input: the EXISTING rule set to enhance ---
    # [{"rule_id": "E1", "condition": "`ssn_applications_7d` >= 4",
    #   "tier": "DENY"}, ...] - conditions use the same SQL syntax as
    # module 34 produces.
    "existing_rules": json.loads(os.environ.get(
        "AO_EXISTING_RULES_JSON", "[]")),
    "existing_version": os.environ.get("AO_EXISTING_VERSION", "v1"),
    "new_version": os.environ.get("AO_NEW_VERSION", "v2"),
    # --- Mining / tier controls (same meaning as module 34) ---
    "num_bins": 10,
    "min_support": 200,
    "min_lift": 3.0,
    "max_fpr": 0.02,              # HARD budget for the ENHANCED set too
    "max_new_rules": 5,           # cap on rules added in one enhancement
    "target_capture_goal": 0.80,
    "seed": 42,
    "deny_fraud_rate": 0.20,
    "review_fraud_rate": 0.03,
    # --- Enhancement acceptance controls ---
    "capture_tolerance": 0.002,   # OOT capture may dip this much IF
                                  # friction (decline+review) improves
    "redundant_capture": 0.005,   # incremental capture below this =
                                  # rule adds almost nothing unique
    # --- Report ---
    "report_path": os.environ.get(
        "AO_ENHANCEMENT_REPORT_PATH",
        "account_opening_enhancement_report.md"),
}


def get_spark(app_name: str = "account-opening-rule-set-enhancement"
              ) -> SparkSession:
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
# STEP 1 (CONT.) - LOAD + VALIDATE THE EXISTING RULE SET
# ===========================================================================
def load_existing_rules(raw_rules: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Validate the existing rule set input and normalize its shape.

    Each rule needs rule_id, condition (SQL string) and tier
    (DENY / REVIEW). 'precision' is filled in from the baseline scoring
    before any metrics run - the decision engine orders rules by it.
    """
    rules = []
    seen = set()
    for r in raw_rules:
        for key in ("rule_id", "condition", "tier"):
            if key not in r:
                raise ValueError(f"existing rule missing '{key}': {r}")
        if r["tier"] not in ("DENY", "REVIEW"):
            raise ValueError(f"rule {r['rule_id']}: tier must be DENY or "
                             f"REVIEW, got {r['tier']}")
        if r["rule_id"] in seen:
            raise ValueError(f"duplicate rule_id: {r['rule_id']}")
        seen.add(r["rule_id"])
        rules.append({"rule_id": r["rule_id"], "condition": r["condition"],
                      "tier": r["tier"], "feature": r.get("feature", ""),
                      "precision": 0.0})
    if not rules:
        raise ValueError("existing rule set is empty - nothing to enhance")
    print(f"[STEP 1] existing rule set loaded: {len(rules)} rules")
    return rules


# ===========================================================================
# STEP 3 - PER-RULE DIAGNOSIS (pure)
# ===========================================================================
def diagnose_rules(train_metrics: Dict[str, Any],
                   oot_metrics: Dict[str, Any],
                   deny_fraud_rate: float, review_fraud_rate: float,
                   redundant_capture: float) -> List[Dict[str, Any]]:
    """PURE: one diagnosis row per existing rule, with a suggested action.

    Signals used:
      * unique value   - incremental capture (fraud only this rule gets)
      * tier fit       - OOT fraud rate vs the rule's tier floor
      * value for cost - fraud rate vs review floor (below it, the rule
                         flags mostly good applicants)
      * stability      - train -> OOT degradation (module 34's flags)
    Suggestions are STARTING POINTS: the enhancement passes still have
    to prove each change on OOT before it is accepted.
    """
    train_by_id = {r["rule_id"]: r for r in train_metrics["per_rule"]}
    oot_by_id = {r["rule_id"]: r for r in oot_metrics["per_rule"]}
    degraded = set()
    for flag in flag_degradation(train_metrics, oot_metrics):
        degraded.add(flag.split(" ")[0])  # flags start with the rule_id

    diagnosis = []
    for rule_id, tr in train_by_id.items():
        oo = oot_by_id.get(rule_id, {})
        tier = tr["tier"]
        floor = deny_fraud_rate if tier == "DENY" else review_fraud_rate
        if oo.get("incremental_capture", 0.0) < redundant_capture \
                and oo.get("fraud_rate", 0.0) < review_fraud_rate:
            action = "REMOVE (redundant and weak on OOT)"
        elif oo.get("fraud_rate", 0.0) < floor:
            action = ("RETIER DOWN or REMOVE (OOT fraud rate below tier "
                      "floor)") if tier == "DENY" else \
                     "REMOVE (OOT fraud rate below review floor)"
        elif rule_id in degraded:
            action = "RETUNE / REVIEW (degrading on OOT)"
        else:
            action = "KEEP (retune sweep will still be tried)"
        diagnosis.append({
            "rule_id": rule_id, "condition": tr["condition"], "tier": tier,
            "train_fraud_rate": tr["fraud_rate"],
            "oot_fraud_rate": oo.get("fraud_rate", 0.0),
            "train_capture": tr["fraud_capture_rate"],
            "oot_capture": oo.get("fraud_capture_rate", 0.0),
            "unique_capture_oot": oo.get("incremental_capture", 0.0),
            "oot_fpr": oo.get("fpr", 0.0),
            "decline_contribution": oo.get("decline_contribution", 0.0),
            "review_contribution": oo.get("review_contribution", 0.0),
            "degraded": rule_id in degraded,
            "suggested_action": action,
        })
    return diagnosis


# ===========================================================================
# STEP 4 - ACCEPTANCE GATE (pure)
# ===========================================================================
def compare_strategies(new: Dict[str, Any], old: Dict[str, Any],
                       max_fpr: float,
                       capture_tolerance: float) -> Tuple[bool, str]:
    """PURE: should a tentative change replace the current strategy?

    Works on strategy metric dicts (module 34's compute_decision_metrics
    output ['strategy']). Accept when, on OOT:
      * the FPR budget is respected, AND
      * fraud capture improves (strictly), OR capture holds within
        tolerance while total friction (decline + review rate) falls.
    Everything else is rejected - including changes that only look good
    on training data, which never reach this gate.
    """
    ns, os_ = new["strategy"], old["strategy"]
    if ns["fpr"] > max_fpr:
        return False, (f"FPR {_pct(ns['fpr'])} would breach the "
                       f"{_pct(max_fpr)} budget")
    capture_gain = ns["fraud_capture_rate"] - os_["fraud_capture_rate"]
    friction_gain = ((os_["decline_rate"] + os_["review_rate"])
                     - (ns["decline_rate"] + ns["review_rate"]))
    if capture_gain > 0:
        return True, (f"capture {_pct(os_['fraud_capture_rate'])} -> "
                      f"{_pct(ns['fraud_capture_rate'])} on OOT")
    if capture_gain >= -capture_tolerance and friction_gain > 0:
        return True, (f"capture holds ({_pct(ns['fraud_capture_rate'])}) "
                      f"and friction falls by {_pct(friction_gain)}")
    return False, (f"no OOT improvement: capture delta "
                   f"{_pct(capture_gain)}, friction delta "
                   f"{_pct(-friction_gain)}")


_THRESHOLD_RE = re.compile(
    r"^`(?P<feature>[A-Za-z0-9_]+)`\s*(?P<op>>=|<)\s*"
    r"(?P<value>-?\d+(?:\.\d+)?)$")


def parse_threshold_condition(condition: str) -> Optional[Dict[str, Any]]:
    """PURE: parse a single-threshold rule condition, or return None.

    '`ssn_applications_7d` >= 4' -> {feature, op, value}. Band rules,
    categorical rules and compound conditions return None - they are
    not auto-retuned (diagnosis + retier/removal still apply to them).
    """
    m = _THRESHOLD_RE.match(condition.strip())
    if not m:
        return None
    return {"feature": m.group("feature"), "op": m.group("op"),
            "value": float(m.group("value"))}


# ===========================================================================
# STEP 4 (CONT.) - TENTATIVE EVALUATION + THE FOUR PASSES
# ===========================================================================
def _sync_precision(rules: List[Dict[str, Any]],
                    train_metrics: Dict[str, Any]) -> None:
    """Fill each rule's 'precision' from its TRAINING fraud rate.

    The decision engine orders rules by precision; after any change to
    the set, precision is re-synced from the freshest training metrics
    so ordering always reflects measured performance.
    """
    by_id = {r["rule_id"]: r for r in train_metrics["per_rule"]}
    for r in rules:
        if r["rule_id"] in by_id:
            r["precision"] = by_id[r["rule_id"]]["fraud_rate"]


def _evaluate(train_df: DataFrame, oot_df: DataFrame,
              rules: List[Dict[str, Any]], target_column: str,
              segment_column: Optional[str]
              ) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """Score a candidate rule list on both windows (module 34 engine)."""
    train_hits = build_hit_matrix(train_df, rules, target_column,
                                  segment_column)
    oot_hits = build_hit_matrix(oot_df, rules, target_column,
                                segment_column)
    return (compute_decision_metrics(train_hits, rules),
            compute_decision_metrics(oot_hits, rules))


def _try_change(current_rules: List[Dict[str, Any]],
                candidate_rules: List[Dict[str, Any]],
                train_df: DataFrame, oot_df: DataFrame,
                current_oot: Dict[str, Any], target_column: str,
                segment_column: Optional[str], max_fpr: float,
                capture_tolerance: float, change_log: List[Dict[str, Any]],
                action: str, rule_id: str, detail: str
                ) -> Tuple[List[Dict[str, Any]], Dict[str, Any], Dict[str, Any]]:
    """Tentatively apply one change; keep it only if the OOT gate passes.

    Returns (rules, train_metrics, oot_metrics) - the candidate's when
    accepted, the current state's when rejected. Either way the attempt
    is written to the change log with the gate's reason: Model Risk
    sees what was tried and rejected, not just what shipped.
    """
    cand_train, cand_oot = _evaluate(train_df, oot_df, candidate_rules,
                                     target_column, segment_column)
    accept, reason = compare_strategies(cand_oot, current_oot, max_fpr,
                                        capture_tolerance)
    change_log.append({"action": action, "rule_id": rule_id,
                       "detail": detail, "accepted": accept,
                       "reason": reason})
    print(f"  [{action}] {rule_id}: {detail} -> "
          f"{'ACCEPTED' if accept else 'REJECTED'} ({reason})")
    if accept:
        _sync_precision(candidate_rules, cand_train)
        return candidate_rules, cand_train, cand_oot
    cur_train, _ = _evaluate(train_df, oot_df, current_rules,
                             target_column, segment_column)
    return current_rules, cur_train, current_oot


def _pass_removals(rules, diagnosis, train_df, oot_df, train_metrics,
                   oot_metrics, target_column, segment_column, max_fpr,
                   capture_tolerance, change_log):
    """Pass A: try removing every rule the diagnosis marked as removable."""
    for d in diagnosis:
        if not d["suggested_action"].startswith("REMOVE"):
            continue
        rid = d["rule_id"]
        if rid not in [r["rule_id"] for r in rules]:
            continue
        candidate = [r for r in rules if r["rule_id"] != rid]
        if not candidate:
            continue
        rules, train_metrics, oot_metrics = _try_change(
            rules, candidate, train_df, oot_df, oot_metrics,
            target_column, segment_column, max_fpr, capture_tolerance,
            change_log, "REMOVE", rid,
            f"diagnosis: {d['suggested_action']}; OOT unique capture "
            f"{_pct(d['unique_capture_oot'])}, OOT fraud rate "
            f"{_pct(d['oot_fraud_rate'])}")
    return rules, train_metrics, oot_metrics


def _retune_candidate(train_df: DataFrame, rule: Dict[str, Any],
                      target_column: str, num_bins: int,
                      min_support: int) -> Optional[Dict[str, Any]]:
    """Sweep a threshold rule's cutoff on TRAINING data; best-F1 wins.

    Only single-threshold rules (parse_threshold_condition) retune.
    The sweep scores standalone rule performance; whether the new
    cutoff actually helps the STRATEGY is decided by the OOT gate.
    """
    parsed = parse_threshold_condition(rule["condition"])
    if parsed is None:
        return None
    feature, op = parsed["feature"], parsed["op"]
    edges = train_df.approxQuantile(
        feature, [i / num_bins for i in range(1, num_bins)], 0.01)
    edges = sorted(set(float(e) for e in edges))
    candidates = [{"feature": feature,
                   "condition": f"`{feature}` {op} {e}"}
                  for e in edges if e != parsed["value"]]
    if not candidates:
        return None
    totals = train_df.agg(
        F.sum(when(col(target_column) == 1, 1).otherwise(0)).alias("pos"),
        F.sum(when(col(target_column) == 0, 1).otherwise(0)).alias("neg"),
    ).collect()[0]
    scored = evaluate_candidates(train_df, candidates, target_column,
                                 int(totals["pos"]), int(totals["neg"]))
    eligible = [s for s in scored
                if s["support"] >= min_support and s["tp"] > 0]
    if not eligible:
        return None
    eligible.sort(key=lambda s: (s["f1"], s["precision"]), reverse=True)
    best = eligible[0]
    return {"condition": best["condition"],
            "train_fraud_rate": best["precision"],
            "train_f1": best["f1"]}


def _pass_retunes(rules, train_df, oot_df, train_metrics, oot_metrics,
                  target_column, segment_column, max_fpr,
                  capture_tolerance, change_log, num_bins, min_support):
    """Pass B: try a swept threshold for every threshold rule."""
    for rule in list(rules):
        best = _retune_candidate(train_df, rule, target_column,
                                 num_bins, min_support)
        if best is None or best["condition"] == rule["condition"]:
            continue
        candidate = [dict(r) for r in rules]
        for r in candidate:
            if r["rule_id"] == rule["rule_id"]:
                r["condition"] = best["condition"]
        rules, train_metrics, oot_metrics = _try_change(
            rules, candidate, train_df, oot_df, oot_metrics,
            target_column, segment_column, max_fpr, capture_tolerance,
            change_log, "RETUNE", rule["rule_id"],
            f"{rule['condition']} -> {best['condition']} (best train "
            f"F1 {best['train_f1']:.3f} in the threshold sweep)")
    return rules, train_metrics, oot_metrics


def _pass_retier(rules, train_metrics, oot_metrics, train_df, oot_df,
                 target_column, segment_column, max_fpr,
                 capture_tolerance, change_log, deny_fraud_rate,
                 review_fraud_rate):
    """Pass C: re-derive every tier from current TRAINING fraud rates.

    A rule whose fraud rate fell below its tier is demoted (DENY ->
    REVIEW, or out of the strategy); a strong REVIEW rule is promoted.
    Applied as one package and gated on OOT like every other change.
    """
    by_id = {r["rule_id"]: r for r in train_metrics["per_rule"]}
    candidate = [dict(r) for r in rules]
    changes = []
    for r in candidate:
        measured = by_id.get(r["rule_id"])
        if measured is None:
            continue
        new_tier = assign_rule_tier(measured["fraud_rate"],
                                    deny_fraud_rate, review_fraud_rate)
        if new_tier != r["tier"]:
            changes.append(f"{r['rule_id']}: {r['tier']} -> {new_tier} "
                           f"(train fraud rate "
                           f"{_pct(measured['fraud_rate'])})")
            r["tier"] = new_tier
    if not changes:
        print("  [RETIER] no tier changes warranted")
        return rules, train_metrics, oot_metrics
    return _try_change(
        rules, candidate, train_df, oot_df, oot_metrics, target_column,
        segment_column, max_fpr, capture_tolerance, change_log,
        "RETIER", "ALL", "; ".join(changes))


def _pass_additions(rules, train_df, oot_df, train_metrics, oot_metrics,
                    target_column, segment_column, feature_columns,
                    categorical_columns, num_bins, min_support, min_lift,
                    max_fpr, capture_tolerance, change_log, max_new_rules,
                    target_capture_goal, deny_fraud_rate,
                    review_fraud_rate):
    """Pass D: mine rules from the fraud the current set MISSES.

    Candidates are generated and greedily selected on the RESIDUAL
    population - applications the current strategy approves - so every
    candidate's value is fraud the live set fails to catch today. Each
    addition is then tiered by its full-training fraud rate and gated
    on OOT individually.
    """
    if not rules:
        return rules, train_metrics, oot_metrics
    covered = " OR ".join(f"({r['condition']})" for r in rules
                          if r["tier"] in ("DENY", "REVIEW"))
    residual = train_df.filter(f"NOT ({covered})")
    candidates, _profile = generate_candidate_rules(
        residual, target_column, feature_columns, categorical_columns,
        num_bins, min_support, min_lift)
    if not candidates:
        print("  [ADD] no candidates found in residual fraud")
        return rules, train_metrics, oot_metrics
    mined = greedy_rule_selection(
        residual, candidates, target_column, min_support, min_lift,
        max_fpr, max_new_rules, target_capture_goal)
    existing_conditions = {r["condition"] for r in rules}
    n = 0
    for cand in mined:
        if cand["condition"] in existing_conditions:
            continue
        n += 1
        new_rule = {"rule_id": f"N{n}", "condition": cand["condition"],
                    "feature": cand.get("feature", ""), "tier": "REVIEW",
                    "precision": cand["precision"]}
        candidate = [dict(r) for r in rules] + [new_rule]
        # Tier the new rule by its fraud rate inside the FULL strategy
        # on training data - not just inside the residual population.
        cand_train, _cand_oot = _evaluate(train_df, oot_df, candidate,
                                          target_column, segment_column)
        measured = {r["rule_id"]: r
                    for r in cand_train["per_rule"]}.get(f"N{n}")
        if measured is None:
            continue
        new_rule["tier"] = assign_rule_tier(measured["fraud_rate"],
                                            deny_fraud_rate,
                                            review_fraud_rate)
        if new_rule["tier"] == "NONE":
            change_log.append({
                "action": "ADD", "rule_id": f"N{n}",
                "detail": f"{cand['condition']} - fraud rate "
                          f"{_pct(measured['fraud_rate'])} below the "
                          "review floor in the full strategy",
                "accepted": False, "reason": "tier NONE - not deployed"})
            print(f"  [ADD] N{n}: {cand['condition']} -> SKIPPED "
                  "(fraud rate below review floor)")
            continue
        candidate = [dict(r) for r in rules] + [new_rule]
        rules, train_metrics, oot_metrics = _try_change(
            rules, candidate, train_df, oot_df, oot_metrics,
            target_column, segment_column, max_fpr, capture_tolerance,
            change_log, "ADD", f"N{n}",
            f"new rule from residual fraud: {cand['condition']} "
            f"(tier {new_rule['tier']})")
        existing_conditions.add(cand["condition"])
    return rules, train_metrics, oot_metrics


# ===========================================================================
# STEP 5 - ENHANCEMENT REPORT (pure Markdown)
# ===========================================================================
def _strategy_row(label: str, s: Dict[str, Any]) -> str:
    return (f"| {label} | {_pct(s['approval_rate'])} "
            f"| {_pct(s['decline_rate'])} | {_pct(s['review_rate'])} "
            f"| {_pct(s['fraud_capture_rate'])} | {_pct(s['fpr'])} "
            f"| {_pct(s['decline_fpr'])} "
            f"| {_pct(s['approved_fraud_rate'])} "
            f"| {s['f1']:.3f} / {s['mcc']:.3f} |")


def build_enhancement_report(
    existing_version: str, new_version: str, windows: Dict[str, Any],
    existing_rules: List[Dict[str, Any]],
    baseline_train: Dict[str, Any], baseline_oot: Dict[str, Any],
    diagnosis: List[Dict[str, Any]], change_log: List[Dict[str, Any]],
    enhanced_rules: List[Dict[str, Any]],
    enhanced_train: Dict[str, Any], enhanced_oot: Dict[str, Any],
    max_fpr: float,
) -> str:
    """PURE: the enhancement analysis report for Model Risk + leaders.

    Leads with the headline deltas, then shows its work: baseline,
    per-rule diagnosis, the full change log (accepted AND rejected,
    with the OOT evidence), the before/after comparison, the final
    rule set, monitoring, and the prior version for rollback.
    """
    b, e = baseline_oot["strategy"], enhanced_oot["strategy"]
    lines = [
        f"# Rule Set Enhancement Report — Account Opening Fraud "
        f"({existing_version} → {new_version})",
        "",
        "## Executive summary (for analytics leaders)",
        f"Enhancement of the {existing_version} account-opening rule set, "
        f"validated out-of-time ({windows['oot_start']} to "
        f"{windows['oot_end']}). Versus the existing rule set on OOT: "
        f"approval rate {_pct(b['approval_rate'])} → "
        f"**{_pct(e['approval_rate'])}**, decline rate "
        f"{_pct(b['decline_rate'])} → **{_pct(e['decline_rate'])}**, "
        f"in-review rate {_pct(b['review_rate'])} → "
        f"**{_pct(e['review_rate'])}**, fraud capture "
        f"{_pct(b['fraud_capture_rate'])} → "
        f"**{_pct(e['fraud_capture_rate'])}**, FPR {_pct(b['fpr'])} → "
        f"**{_pct(e['fpr'])}** (budget {_pct(max_fpr)}), fraud inside "
        f"approvals {_pct(b['approved_fraud_rate'])} → "
        f"**{_pct(e['approved_fraud_rate'])}**. "
        f"{sum(1 for c in change_log if c['accepted'])} of "
        f"{len(change_log)} proposed changes were accepted on OOT "
        "evidence; the rest were rejected and are logged below.",
        "",
        "## 1. Baseline — existing rule set, as-is",
        "| Window | Approval | Decline | Review | Fraud capture | FPR | Decline FPR | Fraud in approvals | F1 / MCC |",
        "|---|---|---|---|---|---|---|---|---|",
        _strategy_row("Training", baseline_train["strategy"]),
        _strategy_row("OOT", b),
        "",
        "## 2. Per-rule diagnosis (existing rules)",
        "| Rule | Tier | Train fraud rate | OOT fraud rate | OOT capture | Unique capture (OOT) | OOT FPR | Suggested action |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for d in diagnosis:
        lines.append(
            f"| {d['rule_id']} | {d['tier']} "
            f"| {_pct(d['train_fraud_rate'])} | {_pct(d['oot_fraud_rate'])} "
            f"| {_pct(d['oot_capture'])} "
            f"| {_pct(d['unique_capture_oot'])} | {_pct(d['oot_fpr'])} "
            f"| {d['suggested_action']} |")
    lines += [
        "",
        "## 3. Change log (every change was gated on OOT)",
        "| Action | Rule | Detail | Verdict | OOT evidence |",
        "|---|---|---|---|---|",
    ]
    for c in change_log:
        lines.append(
            f"| {c['action']} | {c['rule_id']} | {c['detail']} "
            f"| {'ACCEPTED' if c['accepted'] else 'REJECTED'} "
            f"| {c['reason']} |")
    lines += [
        "",
        "## 4. Before / after — OOT comparison",
        "| Metric | Existing (" + existing_version + ") | Enhanced ("
        + new_version + ") |",
        "|---|---|---|",
        f"| Approval rate | {_pct(b['approval_rate'])} | {_pct(e['approval_rate'])} |",
        f"| Decline rate | {_pct(b['decline_rate'])} | {_pct(e['decline_rate'])} |",
        f"| In-review rate | {_pct(b['review_rate'])} | {_pct(e['review_rate'])} |",
        f"| Fraud capture rate | {_pct(b['fraud_capture_rate'])} | {_pct(e['fraud_capture_rate'])} |",
        f"| FPR (flagged) | {_pct(b['fpr'])} | {_pct(e['fpr'])} |",
        f"| Decline-only FPR | {_pct(b['decline_fpr'])} | {_pct(e['decline_fpr'])} |",
        f"| Fraud rate in approvals | {_pct(b['approved_fraud_rate'])} | {_pct(e['approved_fraud_rate'])} |",
        "",
        f"## 5. Enhanced rule set ({new_version})",
        "| Rule | Condition | Tier | OOT fraud rate | OOT capture | OOT FPR |",
        "|---|---|---|---|---|---|",
    ]
    oot_by_id = {r["rule_id"]: r for r in enhanced_oot["per_rule"]}
    for r in enhanced_rules:
        oo = oot_by_id.get(r["rule_id"], {})
        lines.append(
            f"| {r['rule_id']} | `{r['condition']}` | {r['tier']} "
            f"| {_pct(oo.get('fraud_rate', 0))} "
            f"| {_pct(oo.get('fraud_capture_rate', 0))} "
            f"| {_pct(oo.get('fpr', 0))} |")
    lines += [
        "",
        "## 6. Post-deployment monitoring plan",
        f"- Track {new_version} with monitor_rule_performance() against "
        "this OOT baseline each production period.",
        "- Alert on decline / review rate creep (friction), fraud rate "
        "inside approvals breaching its limit (leakage), a DENY rule "
        "decaying below its tier floor, or any rule stopping firing.",
        "- Added and retuned rules get special attention in their first "
        "periods - they carry the least live evidence.",
        "",
        "## 7. Limitations and assumptions",
        "- Enhancements are validated on one OOT window; a second, later "
        "window is recommended before treating gains as permanent.",
        "- Threshold retunes search the same quantile grid used in "
        "development; finer grids may find marginally better cutoffs.",
        "- Fraud labels assumed mature in both windows.",
        "",
        f"## 8. Rollback — prior version ({existing_version}) rule list",
        "Redeploy these rules to roll back:",
        "```json",
        json.dumps([{"rule_id": r["rule_id"], "condition": r["condition"],
                     "tier": r["tier"]} for r in existing_rules],
                   indent=2),
        "```",
        "",
    ]
    return "\n".join(lines)


# ===========================================================================
# ORCHESTRATOR + MAIN
# ===========================================================================
def enhance_rule_set(
    spark: SparkSession, train_df: DataFrame, oot_df: DataFrame,
    existing_rules: List[Dict[str, Any]],
    target_column: str, application_date_column: str,
    feature_columns: List[str], categorical_columns: List[str],
    segment_column: Optional[str] = None,
    num_bins: int = 10, min_support: int = 200, min_lift: float = 3.0,
    max_fpr: float = 0.02, max_new_rules: int = 5,
    target_capture_goal: float = 0.80,
    deny_fraud_rate: float = 0.20, review_fraud_rate: float = 0.03,
    capture_tolerance: float = 0.002, redundant_capture: float = 0.005,
) -> Dict[str, Any]:
    """Full enhancement flow with every input explicit.

    Baseline -> diagnosis -> REMOVE -> RETUNE -> RETIER -> ADD, each
    change gated on OOT by compare_strategies(). Returns everything
    the enhancement report needs.
    """
    windows = check_time_split(train_df, oot_df, application_date_column)

    rules = [dict(r) for r in existing_rules]
    base_train, base_oot = _evaluate(train_df, oot_df, rules,
                                     target_column, segment_column)
    _sync_precision(rules, base_train)
    # Re-score with synced precision so ordering matches the engine's.
    base_train, base_oot = _evaluate(train_df, oot_df, rules,
                                     target_column, segment_column)
    diagnosis = diagnose_rules(base_train, base_oot, deny_fraud_rate,
                               review_fraud_rate, redundant_capture)
    print(f"[STEP 2] baseline OOT: approval "
          f"{_pct(base_oot['strategy']['approval_rate'])}, decline "
          f"{_pct(base_oot['strategy']['decline_rate'])}, review "
          f"{_pct(base_oot['strategy']['review_rate'])}, capture "
          f"{_pct(base_oot['strategy']['fraud_capture_rate'])}, FPR "
          f"{_pct(base_oot['strategy']['fpr'])}")
    for d in diagnosis:
        print(f"  [diagnosis] {d['rule_id']} [{d['tier']}]: "
              f"{d['suggested_action']}")

    change_log: List[Dict[str, Any]] = []
    cur_train, cur_oot = base_train, base_oot
    rules, cur_train, cur_oot = _pass_removals(
        rules, diagnosis, train_df, oot_df, cur_train, cur_oot,
        target_column, segment_column, max_fpr, capture_tolerance,
        change_log)
    rules, cur_train, cur_oot = _pass_retunes(
        rules, train_df, oot_df, cur_train, cur_oot, target_column,
        segment_column, max_fpr, capture_tolerance, change_log,
        num_bins, min_support)
    rules, cur_train, cur_oot = _pass_retier(
        rules, cur_train, cur_oot, train_df, oot_df, target_column,
        segment_column, max_fpr, capture_tolerance, change_log,
        deny_fraud_rate, review_fraud_rate)
    rules, cur_train, cur_oot = _pass_additions(
        rules, train_df, oot_df, cur_train, cur_oot, target_column,
        segment_column, feature_columns, categorical_columns, num_bins,
        min_support, min_lift, max_fpr, capture_tolerance, change_log,
        max_new_rules, target_capture_goal, deny_fraud_rate,
        review_fraud_rate)

    enhanced = [r for r in rules if r["tier"] in ("DENY", "REVIEW")]
    print(f"[STEP 4] enhancement complete: {len(existing_rules)} -> "
          f"{len(enhanced)} rules; OOT capture "
          f"{_pct(base_oot['strategy']['fraud_capture_rate'])} -> "
          f"{_pct(cur_oot['strategy']['fraud_capture_rate'])}, approval "
          f"{_pct(base_oot['strategy']['approval_rate'])} -> "
          f"{_pct(cur_oot['strategy']['approval_rate'])}")
    return {"windows": windows, "baseline_train": base_train,
            "baseline_oot": base_oot, "diagnosis": diagnosis,
            "change_log": change_log, "enhanced_rules": enhanced,
            "enhanced_train": cur_train, "enhanced_oot": cur_oot}


def make_demo_existing_rules() -> List[Dict[str, Any]]:
    """A deliberately imperfect 'live' rule set for the demo.

    E1's threshold is stale (>= 4 where >= 3 catches more), E3's window
    is too wide (< 30 days where the signal is < 7), E5 flags HIGH
    bureau scores - mostly good applicants, near-zero fraud - and no
    rule covers address mismatch or unverified ID, so residual-fraud
    mining has something real to find.
    """
    return load_existing_rules([
        {"rule_id": "E1", "condition": "`ssn_applications_7d` >= 4",
         "tier": "DENY"},
        {"rule_id": "E2", "condition": "`email_age_days` < 30",
         "tier": "REVIEW"},
        {"rule_id": "E3", "condition": "`device_age_days` < 30",
         "tier": "REVIEW"},
        {"rule_id": "E4", "condition": "`ip_country` IN ('NG', 'RU')",
         "tier": "REVIEW"},
        {"rule_id": "E5", "condition": "`bureau_score` >= 750",
         "tier": "REVIEW"},
    ])


def _print_comparison(baseline: Dict[str, Any],
                      enhanced: Dict[str, Any], label: str) -> None:
    b, e = baseline["strategy"], enhanced["strategy"]
    print(f"\n============= BEFORE / AFTER ({label}) =============")
    for name, key in (("approval rate", "approval_rate"),
                      ("decline rate", "decline_rate"),
                      ("in-review rate", "review_rate"),
                      ("fraud capture", "fraud_capture_rate"),
                      ("FPR (flagged)", "fpr"),
                      ("fraud in approvals", "approved_fraud_rate")):
        print(f"  {name:<20} {_pct(b[key])} -> {_pct(e[key])}")
    print("=====================================================")


def main() -> None:
    """Full flow: load -> baseline -> enhance -> report -> monitor."""
    spark = get_spark()
    cfg = CONFIG

    timeframes = None
    if os.environ.get("DEMO_MODE") == "1":
        print("[main] DEMO_MODE - synthetic historical data, segmented "
              "by timeframe, with an imperfect existing rule set")
        history = make_demo_history(spark, cfg["seed"])
        train_df, oot_df = segment_train_oot(
            history, cfg["application_date_column"], cfg["train_start"],
            cfg["train_end"], cfg["oot_start"], cfg["oot_end"])
        existing = make_demo_existing_rules()
    elif cfg["historical_source"]:
        history = read_source(spark, cfg["historical_source"], "historical")
        train_df, oot_df = segment_train_oot(
            history, cfg["application_date_column"], cfg["train_start"],
            cfg["train_end"], cfg["oot_start"], cfg["oot_end"])
        existing = load_existing_rules(cfg["existing_rules"])
    else:
        train_df = read_source(spark, cfg["training_source"], "training")
        oot_df = read_source(spark, cfg["oot_source"], "OOT")
        existing = load_existing_rules(cfg["existing_rules"])

    result = enhance_rule_set(
        spark, train_df, oot_df, existing,
        target_column=cfg["target_column"],
        application_date_column=cfg["application_date_column"],
        feature_columns=cfg["feature_columns"],
        categorical_columns=cfg["categorical_columns"],
        segment_column=cfg["segment_column"],
        num_bins=cfg["num_bins"], min_support=cfg["min_support"],
        min_lift=cfg["min_lift"], max_fpr=cfg["max_fpr"],
        max_new_rules=cfg["max_new_rules"],
        target_capture_goal=cfg["target_capture_goal"],
        deny_fraud_rate=cfg["deny_fraud_rate"],
        review_fraud_rate=cfg["review_fraud_rate"],
        capture_tolerance=cfg["capture_tolerance"],
        redundant_capture=cfg["redundant_capture"])

    _print_comparison(result["baseline_oot"], result["enhanced_oot"],
                      "OOT")

    report = build_enhancement_report(
        cfg["existing_version"], cfg["new_version"], result["windows"],
        existing, result["baseline_train"], result["baseline_oot"],
        result["diagnosis"], result["change_log"],
        result["enhanced_rules"], result["enhanced_train"],
        result["enhanced_oot"], cfg["max_fpr"])
    with open(cfg["report_path"], "w") as fh:
        fh.write(report)
    print(f"\n[STEP 5] enhancement report written to {cfg['report_path']}")
    print(f"\nENHANCED RULE SET ({cfg['new_version']}):")
    for r in result["enhanced_rules"]:
        print(f"  {r['rule_id']} [{r['tier']}] {r['condition']}")

    if os.environ.get("DEMO_MODE") == "1":
        # Demonstrate monitoring of the ENHANCED set: OOT window as the
        # first live period, baselined on its own OOT performance.
        path = "/tmp/ao_enh_demo_oot.parquet"
        oot_df.write.mode("overwrite").parquet(path)
        monitor_rule_performance(
            spark, {"type": "parquet", "path": path},
            result["enhanced_rules"], cfg["target_column"],
            baseline_metrics=result["enhanced_oot"],
            deny_fraud_rate=cfg["deny_fraud_rate"],
            segment_column=cfg["segment_column"])
    spark.stop()


if __name__ == "__main__":
    main()
