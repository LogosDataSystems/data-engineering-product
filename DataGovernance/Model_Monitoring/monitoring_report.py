"""
40. Model Monitoring Program Report: One Voice for Model Risk + Leaders
========================================================================
Azure Data Engineering Product | Python (pandas only for the core)

Part of the Model Monitoring Program. The activity modules
(psi_monitoring, roc_auc_monitoring, distribution_charts,
score_stability_monitoring, calibration_monitoring,
data_quality_monitoring, segment_monitoring) each produce metrics,
a GREEN / AMBER / RED status and alerts. This module turns those
into the single program report:

  * Executive summary for LEADERSHIP - overall model health, the top
    issues in plain language, recommended posture.
  * Model Risk section - per-activity status table, every alert with
    severity, issue attribution guidance (data issue vs population
    drift vs genuine model decay - and what evidence separates them),
    recommended actions (CONTINUE / WATCH / RETRAIN / REDEVELOP).
  * Methodology, thresholds, limitations.
  * The INPUTS CHECKLIST - everything the program needs to run
    (also printable on its own: list_inputs()).

The builder is a pure function over activity-result dicts shaped
exactly like the activity modules' return values:
    {"status": "GREEN"|"AMBER"|"RED", "alerts": [...], ...}
so the report can never disagree with the numbers behind it.

Run: python monitoring_report.py   (prints the inputs checklist)
Demo report: DEMO_MODE=1 python monitoring_report.py
"""

import os
from typing import Any, Dict, List

# ---------------------------------------------------------------------------
# THE INPUTS CHECKLIST - everything the monitoring program needs.
# ---------------------------------------------------------------------------
INPUTS_CHECKLIST: List[Dict[str, str]] = [
    {"item": "Model inventory entry",
     "detail": "model name/ID, version, owner, deployment date, "
               "business purpose, materiality tier",
     "needed_by": "all activities, report"},
    {"item": "Score field(s)",
     "detail": "the exact column name(s) of the production score(s), "
               "and score direction (higher = riskier or lower = riskier)",
     "needed_by": "ROC AUC, CSI, distribution, calibration, segments"},
    {"item": "Decision field + thresholds",
     "detail": "the production decision column (APPROVE/DENY/REVIEW) "
               "and the score cutoffs behind it",
     "needed_by": "decision monitoring, segments, calibration"},
    {"item": "Model input feature list",
     "detail": "every feature the model consumes, with which are "
               "categorical",
     "needed_by": "PSI, data quality"},
    {"item": "Reference / baseline dataset",
     "detail": "training or OOT data the model was validated on, with "
               "its exact time window - the anchor every drift and "
               "calibration comparison is made against",
     "needed_by": "all activities"},
    {"item": "Production scored dataset (per period)",
     "detail": "application ID, application timestamp, all input "
               "features, score(s), decision - one row per scored "
               "application",
     "needed_by": "all activities"},
    {"item": "Outcome labels",
     "detail": "the bad definition (e.g. fraud confirmed, 90+ DPD), "
               "the label column and the first-bad date column",
     "needed_by": "ROC AUC, calibration, vintage, segments"},
    {"item": "Label maturity window",
     "detail": "how many months before outcomes are considered final; "
               "periods younger than this are reported as provisional",
     "needed_by": "ROC AUC, calibration, vintage"},
    {"item": "Segment fields",
     "detail": "channel, product, geography or other cuts the business "
               "needs performance broken out by",
     "needed_by": "segment monitoring, report"},
    {"item": "Monitoring calendar",
     "detail": "period granularity (monthly default), baseline refresh "
               "policy, reporting cadence and recipients",
     "needed_by": "program"},
    {"item": "Alert thresholds",
     "detail": "GREEN/AMBER/RED cutoffs per activity (PSI/CSI bands, "
               "AUC floors and decay, calibration ratio bands, DQ "
               "tolerances) - defaults ship in each module's CONFIG",
     "needed_by": "all activities"},
    {"item": "Output targets",
     "detail": "where monitoring tables land (Delta paths) for the "
               "report and the Power BI dataset, plus report file path",
     "needed_by": "report, Power BI"},
]


def list_inputs() -> str:
    """The inputs checklist as Markdown - item 4 of the program spec."""
    lines = ["# Model Monitoring Program — Inputs Required", ""]
    for i, entry in enumerate(INPUTS_CHECKLIST, 1):
        lines.append(f"{i}. **{entry['item']}** — {entry['detail']} "
                     f"_(needed by: {entry['needed_by']})_")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# REPORT BUILDER (pure)
# ---------------------------------------------------------------------------
_RANK = {"GREEN": 0, "AMBER": 1, "RED": 2, "NOT RUN": 3}

ACTIVITY_ORDER = [
    ("roc_auc", "ROC AUC (performance)"),
    ("psi", "PSI (input stability)"),
    ("csi", "CSI / score stability"),
    ("distribution", "Distribution charts"),
    ("calibration", "Calibration"),
    ("data_quality", "Data quality"),
    ("segments", "Segment performance"),
]

# What each kind of evidence usually means - attribution guidance for
# the analyst writing the narrative, printed in the report.
ATTRIBUTION_GUIDANCE = [
    ("Data quality RED + anything else RED",
     "Suspect the DATA first: a broken feed explains simultaneous "
     "failures better than a model decaying overnight. Fix and "
     "re-measure before any model action."),
    ("PSI/CSI RED, AUC and calibration GREEN",
     "Population drift: the world moved, the model still works on "
     "the new population. Watch closely; plan revalidation - do not "
     "retrain on drift alone."),
    ("AUC RED, calibration RED, stability GREEN",
     "Genuine model decay: the population is the same but the score "
     "no longer ranks or prices risk. Escalate to retrain / "
     "redevelop."),
    ("Calibration RED, AUC GREEN",
     "Ranking intact, meaning broken: scores misprice risk. Recalibrate "
     "(or adjust cutoffs) before considering a rebuild."),
    ("One segment RED, overall GREEN",
     "Localized problem: a channel/product-specific change. Investigate "
     "that segment's data and mix before touching the global model."),
]


def overall_status(activity_results: Dict[str, Dict[str, Any]]) -> str:
    """Worst status across activities that ran (NOT RUN excluded)."""
    ran = [r.get("status", "NOT RUN") for r in activity_results.values()
           if r.get("status", "NOT RUN") != "NOT RUN"]
    if not ran:
        return "NOT RUN"
    return max(ran, key=lambda s: _RANK[s])


def recommended_posture(status: str,
                        activity_results: Dict[str, Dict[str, Any]]
                        ) -> str:
    """Plain-language posture recommendation from the status pattern."""
    if status == "GREEN":
        return "CONTINUE - model is healthy on every activity this period."
    if status == "AMBER":
        return ("WATCH - no red lines crossed, but at least one activity "
                "needs attention next period; owners named per alert.")
    dq = activity_results.get("data_quality", {}).get("status")
    perf = activity_results.get("roc_auc", {}).get("status")
    if dq == "RED":
        return ("FIX DATA FIRST - data quality is RED; hold model "
                "judgment until the feed is repaired and the period "
                "re-measured.")
    if perf == "RED":
        return ("RETRAIN / REDEVELOP - performance is RED without a "
                "data explanation; escalate to the model owner and "
                "Model Risk.")
    return ("INVESTIGATE - a non-performance activity is RED; follow "
            "the attribution guidance below before deciding.")


def build_program_report(model_name: str, period_label: str,
                         activity_results: Dict[str, Dict[str, Any]],
                         baseline_window: str = "",
                         production_window: str = "") -> str:
    """PURE: assemble the program report (Markdown).

    activity_results maps activity keys (roc_auc, psi, csi,
    distribution, calibration, data_quality, segments) to the dicts
    the activity modules return: {"status": ..., "alerts": [...]}.
    Missing activities are reported as NOT RUN - an honest gap in the
    report beats a silent one.
    """
    status = overall_status(activity_results)
    all_alerts = []
    for key, _label in ACTIVITY_ORDER:
        for a in activity_results.get(key, {}).get("alerts", []):
            all_alerts.append((key, a))
    lines = [
        f"# Model Monitoring Report — {model_name} — {period_label}",
        "",
        "## Executive summary (for leadership)",
        f"Overall model health: **{status}**. "
        f"{recommended_posture(status, activity_results)}",
        f"{len(all_alerts)} alert(s) this period. "
        + (f"Baseline window: {baseline_window}. " if baseline_window
           else "")
        + (f"Production window: {production_window}."
           if production_window else ""),
        "",
        "## 1. Activity status (Model Risk)",
        "| Activity | Status | Alerts |",
        "|---|---|---|",
    ]
    for key, label in ACTIVITY_ORDER:
        r = activity_results.get(key)
        if r is None:
            lines.append(f"| {label} | NOT RUN | - |")
        else:
            lines.append(f"| {label} | {r.get('status', 'NOT RUN')} "
                         f"| {len(r.get('alerts', []))} |")
    lines += ["", "## 2. Alerts and issues", ]
    if all_alerts:
        for key, a in all_alerts:
            lines.append(f"- [{key}] {a}")
    else:
        lines.append("- None this period.")
    lines += ["", "## 3. Attribution guidance", ]
    for pattern, meaning in ATTRIBUTION_GUIDANCE:
        lines.append(f"- **{pattern}** — {meaning}")
    lines += [
        "",
        "## 4. Methodology and thresholds",
        "- Performance: ROC AUC + PR AUC per score x application month "
        "x cumulative MOB bad window (roc_auc_monitoring).",
        "- Stability: PSI per input feature and CSI on the score vs "
        "the baseline population; GREEN < 0.10, AMBER 0.10-0.25, "
        "RED >= 0.25.",
        "- Calibration: actual vs baseline-expected bad rate per score "
        "band; ratio GREEN inside [0.80, 1.25], AMBER inside "
        "[0.67, 1.50], RED outside.",
        "- Data quality: missing-rate delta, out-of-range rate and "
        "new-category rate per input feature vs baseline.",
        "- Segments: AUC floors/decay and bad-rate ratios per segment; "
        "thin segments are reported NOT JUDGED, never silently passed.",
        "",
        "## 5. Limitations",
        "- Outcome-based activities (AUC, calibration, vintage) are "
        "only as final as label maturity allows; young periods are "
        "provisional.",
        "- Statuses summarize distributions; a GREEN period can still "
        "contain individual bands or segments worth a look - the "
        "activity detail tables are the evidence layer.",
        "",
        "## 6. Inputs this program runs on",
        list_inputs().split("\n", 2)[-1],  # checklist without its title
        "",
        "## 7. Dashboard",
        "All activity tables feed the Power BI dashboard specified in "
        "power_bi_dashboard_spec.md (same folder): executive overview, "
        "performance, stability, distribution & calibration, segments "
        "& data quality pages over one shared data model, so the "
        "dashboard and this report can never disagree.",
        "",
    ]
    return "\n".join(lines)


# ===========================================================================
# DEMO + MAIN
# ===========================================================================
def _demo_results() -> Dict[str, Dict[str, Any]]:
    """Synthetic activity results so the report format is demonstrable."""
    return {
        "roc_auc": {"status": "AMBER", "alerts": [
            "fraud_score 2025-09: ROC AUC 0.781 at mob_6 vs 0.823 "
            "baseline - decay watch"]},
        "psi": {"status": "GREEN", "alerts": []},
        "csi": {"status": "AMBER", "alerts": [
            "fraud_score 2025-09: CSI 0.142 (AMBER) - scored population "
            "is drifting from baseline"]},
        "distribution": {"status": "GREEN", "alerts": []},
        "calibration": {"status": "RED", "alerts": [
            "fraud_score 2025-09: calibration RED - bands [1, 2] off "
            "expected (overall ratio 1.34)"]},
        "data_quality": {"status": "GREEN", "alerts": []},
        "segments": {"status": "AMBER", "alerts": [
            "fraud_score segment partner 2025-09 (AMBER): AUC 0.664, "
            "bad rate 6.2%"]},
    }


def main() -> None:
    if os.environ.get("DEMO_MODE") == "1":
        print(build_program_report(
            "Account Opening Fraud Score", "2025-09",
            _demo_results(), baseline_window="2025-01 to 2025-06 (OOT)",
            production_window="2025-09"))
    else:
        print(list_inputs())


if __name__ == "__main__":
    main()
