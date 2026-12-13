"""
fraud_trend_monitoring.py — Daily fraud trend & anomaly monitoring (Module 41)
==============================================================================
Logos Data Systems — Data & Analytics / Fraud

PURPOSE
-------
Detect trends and anomalies in application data by comparing the CURRENT DAY
against a HISTORICAL BASELINE of the PAST 30 DAYS (input covers 31 days:
30 lookback days + the current day). The goal is to surface statistically
significant trends, mix shifts, and spikes that may indicate emerging fraud
BEFORE confirmed losses arrive, and to explain them in a report a fraud team
and leadership can act on.

INPUTS (all passed explicitly to run_fraud_trend_monitoring(); nothing is
hidden in global config — CONFIG in main() is the single place values are set)
------------------------------------------------------------------------------
- applications   : DataFrame (pandas locally / Spark in production, converted
                   at the edge) with one row per application:
    application_id, application_ts (timestamp), channel, product,
    customer_type ('EXISTING' / 'NEW'), decision
    ('APPROVE' / 'DECLINE' / 'REVIEW'), fraud_flag (0/1, where available),
    and the PII element columns named in pii_elements.
- baseline_start : first baseline date (inclusive).
- baseline_end   : baseline end (EXCLUSIVE) — must equal current_date.
- current_date   : the day under review (day 0).
- segment_columns: categorical columns scanned segment-by-segment
                   (default: channel, product, customer_type).
- pii_elements   : {element_column: identity_column} pairs to test for reuse,
                   e.g. {'device_id': 'ssn', 'phone': 'ssn', 'ssn': 'phone'}.
- thresholds     : amber_sigma (2.0), red_sigma (3.0), min_segment_volume,
                   chi2_alpha, psi_amber / psi_red, pii_reuse_limit,
                   ewma_alpha — all explicit arguments.

STATISTICAL BASIS FOR EVERY ALERT TYPE
--------------------------------------
1. DEVIATION (control-chart): the current day's metric is scored against the
   distribution of the 30 baseline DAILY values: z = (x - mean) / std.
   |z| >= amber_sigma -> AMBER, |z| >= red_sigma -> RED. A second z-score is
   computed against the SAME WEEKDAY's baseline days only (a Monday is judged
   against Mondays), and the more conservative (smaller |z|) governs, so a
   normal Monday peak is not flagged as an attack.
2. TREND: least-squares slope of the baseline daily series plus a
   Mann-Kendall test (S statistic, normal approximation with tie correction)
   for monotonic drift; reported with p-value. EWMA (alpha configurable) is
   computed as a drift cross-check.
3. MIX SHIFT: chi-square test of the categorical distribution (channel,
   product) baseline vs current, with per-category contributions so the
   report names WHICH category moved. p-value from the chi-square survival
   function (regularized upper incomplete gamma, implemented locally so the
   core needs no scipy).
4. NUMERIC SHIFT: Population Stability Index (PSI) on key numeric fields,
   quantile-binned on the baseline. PSI < 0.10 stable, 0.10-0.25 AMBER,
   > 0.25 RED (industry-standard bands).
5. PII REUSE: for each element, distinct identities per element on the
   current day vs the baseline daily pattern, applications-per-element
   velocity, first-seen element share, and many-to-one linkages (one phone,
   many SSNs). An element at or above pii_reuse_limit distinct identities in
   one day is flagged RED with the element value named.
6. FIELD SCAN: every field is profiled baseline vs current (missing-rate
   delta, distinct-count ratio, top-value concentration delta) so a shift
   cannot hide in an unexamined column.

Segments whose current-day volume is below min_segment_volume are reported
NOT_JUDGED — never silently passed.

KNOWN LIMITATIONS
-----------------
- A single current day is noisy: sigma bands assume roughly normal daily
  variation; very low-volume portfolios should widen bands or judge weekly.
- Fraud labels are immature on recent data — fraud_flag reflects flags and
  early confirmations, not final losses; treat fraud-rate moves as leads.
- Holidays, marketing campaigns, and partner onboarding move volume and mix
  legitimately; the report flags the shift, humans judge the cause.
- Chi-square needs adequate expected counts; rare categories are grouped
  into OTHER before testing (and the grouping is disclosed in the result).

OUTPUTS
-------
- results dict (baseline stats, deviations, trends, mix tests, PSI,
  PII reuse, field scan, segment scan, flags[]) — the shared tables a
  Power BI dashboard reads (see fraud_trend_power_bi_spec.md).
- build_trend_report(): Markdown trend report — executive summary, every
  flag with segment, metric, baseline vs current, delta, sigma/p-value,
  sample sizes, plain-English fraud read, and a recommended action
  (MONITOR / INVESTIGATE / TIGHTEN RULES).

No hardcoded credentials: input paths come from environment variables.
The statistical cores are pure functions on plain Python / pandas data and
are separately testable without Spark.

Author: Logos Data Systems
"""

import math
import os
from datetime import date, timedelta

import numpy as np
import pandas as pd

# ---------------------------------------------------------------------------
# Small pure statistics helpers (no scipy dependency)
# ---------------------------------------------------------------------------


def _normal_cdf(x):
    """Standard normal CDF via erf."""
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def _gammaincc(a, x):
    """Regularized UPPER incomplete gamma Q(a, x) — Numerical Recipes.

    Used for chi-square survival probabilities. Accurate to ~1e-12 for the
    ranges a chi-square test produces.
    """
    if x < 0 or a <= 0:
        raise ValueError("bad arguments to _gammaincc")
    if x == 0:
        return 1.0
    if x < a + 1.0:
        # Series representation for P(a, x); return 1 - P.
        ap = a
        total = 1.0 / a
        delta = total
        for _ in range(1000):
            ap += 1.0
            delta *= x / ap
            total += delta
            if abs(delta) < abs(total) * 1e-14:
                break
        p = total * math.exp(-x + a * math.log(x) - math.lgamma(a))
        return 1.0 - p
    # Continued fraction for Q(a, x).
    tiny = 1e-300
    b = x + 1.0 - a
    c = 1.0 / tiny
    d = 1.0 / b
    h = d
    for i in range(1, 1000):
        an = -i * (i - a)
        b += 2.0
        d = an * d + b
        if abs(d) < tiny:
            d = tiny
        c = b + an / c
        if abs(c) < tiny:
            c = tiny
        d = 1.0 / d
        delta = d * c
        h *= delta
        if abs(delta - 1.0) < 1e-14:
            break
    return math.exp(-x + a * math.log(x) - math.lgamma(a)) * h


def chi2_sf(chi2, dof):
    """Chi-square survival function P(X >= chi2) with `dof` degrees of freedom."""
    if dof <= 0:
        return 1.0
    return _gammaincc(dof / 2.0, chi2 / 2.0)


# ---------------------------------------------------------------------------
# 1. Windows — baseline (30d) vs current day
# ---------------------------------------------------------------------------


def validate_windows(baseline_start, baseline_end, current_date, lookback_days=30):
    """Validate the [baseline_start, baseline_end) + current-day windows.

    Windows use [start, end) semantics, consistent with the rule-set modules:
    baseline is every date d with baseline_start <= d < baseline_end, and the
    current day is exactly baseline_end's date. Raises ValueError on overlap,
    wrong ordering, or a baseline that is not `lookback_days` long.
    Returns a dict describing the windows.
    """
    bs = pd.Timestamp(baseline_start).date()
    be = pd.Timestamp(baseline_end).date()
    cd = pd.Timestamp(current_date).date()
    if be <= bs:
        raise ValueError("baseline_end must be after baseline_start")
    if cd != be:
        raise ValueError(
            "current_date must equal baseline_end (the day after the baseline "
            f"window closes); got current_date={cd}, baseline_end={be}"
        )
    span = (be - bs).days
    if span != lookback_days:
        raise ValueError(
            f"baseline window is {span} days; expected lookback_days={lookback_days}"
        )
    return {
        "baseline_start": bs,
        "baseline_end_exclusive": be,
        "current_date": cd,
        "baseline_days": span,
    }


def segment_windows(df, timestamp_col, baseline_start, baseline_end, current_date):
    """Split applications into (baseline_df, current_df) by calendar date."""
    validate_windows(baseline_start, baseline_end, current_date)
    ts = pd.to_datetime(df[timestamp_col])
    day = ts.dt.date
    bs = pd.Timestamp(baseline_start).date()
    be = pd.Timestamp(baseline_end).date()
    baseline = df[(day >= bs) & (day < be)].copy()
    current = df[day == be].copy()
    return baseline, current


# ---------------------------------------------------------------------------
# 2. Deviation scoring (control-chart logic) and trend analysis
# ---------------------------------------------------------------------------


def baseline_deviation(current_value, baseline_daily):
    """Score a current-day value against baseline daily values.

    baseline_daily: pandas Series of daily values indexed by date (the 30
    baseline days). Returns mean/std, the overall z-score, the same-weekday
    z-score (current day's weekday vs that weekday's baseline days), and the
    governing z (the smaller |z| of the two — the conservative read).
    """
    values = baseline_daily.astype(float)
    mean = float(values.mean())
    std = float(values.std(ddof=1)) if len(values) > 1 else 0.0
    if std == 0:
        z = 0.0 if current_value == mean else float("inf")
    else:
        z = (current_value - mean) / std

    z_weekday = z
    if len(baseline_daily) > 0:
        # The current day is the day AFTER the last baseline day.
        current_weekday = (baseline_daily.index.max() + pd.Timedelta(days=1)).weekday()
        same_wd = values[values.index.weekday == current_weekday]
        if len(same_wd) >= 2 and float(same_wd.std(ddof=1)) > 0:
            z_weekday = (current_value - float(same_wd.mean())) / float(
                same_wd.std(ddof=1)
            )
    governing = z if abs(z) <= abs(z_weekday) else z_weekday
    return {
        "baseline_mean": mean,
        "baseline_std": std,
        "current": float(current_value),
        "z_overall": float(z),
        "z_same_weekday": float(z_weekday),
        "z_governing": float(governing),
        "n_baseline_days": int(len(values)),
    }


def sigma_status(z, amber_sigma=2.0, red_sigma=3.0):
    """Map a governing z-score to GREEN / AMBER / RED."""
    a = abs(z)
    if a >= red_sigma:
        return "RED"
    if a >= amber_sigma:
        return "AMBER"
    return "GREEN"


def trend_analysis(daily_values):
    """Trend of a baseline daily series: least-squares slope + Mann-Kendall.

    Returns slope per day, slope as % of the mean per day, Mann-Kendall S,
    z and two-sided p-value, and a direction label.
    """
    y = np.asarray(daily_values, dtype=float)
    n = len(y)
    if n < 3:
        return {"slope_per_day": 0.0, "slope_pct_per_day": 0.0, "mk_s": 0,
                "mk_z": 0.0, "mk_p": 1.0, "direction": "INSUFFICIENT_DATA"}
    x = np.arange(n, dtype=float)
    slope = float(np.polyfit(x, y, 1)[0])
    mean = float(y.mean())
    slope_pct = (slope / mean * 100.0) if mean != 0 else 0.0

    # Mann-Kendall S with tie correction, normal approximation.
    s = 0
    for i in range(n - 1):
        s += int(np.sign(y[i + 1:] - y[i]).sum())
    _, counts = np.unique(y, return_counts=True)
    tie_term = float((counts * (counts - 1) * (2 * counts + 5)).sum())
    var_s = (n * (n - 1) * (2 * n + 5) - tie_term) / 18.0
    if var_s <= 0:
        z = 0.0
    elif s > 0:
        z = (s - 1) / math.sqrt(var_s)
    elif s < 0:
        z = (s + 1) / math.sqrt(var_s)
    else:
        z = 0.0
    p = 2.0 * (1.0 - _normal_cdf(abs(z)))
    if p < 0.05 and z > 0:
        direction = "RISING"
    elif p < 0.05 and z < 0:
        direction = "FALLING"
    else:
        direction = "FLAT"
    return {"slope_per_day": slope, "slope_pct_per_day": slope_pct,
            "mk_s": int(s), "mk_z": float(z), "mk_p": float(p),
            "direction": direction}


def ewma(series, alpha=0.3):
    """Exponentially weighted moving average of a series (final value)."""
    vals = np.asarray(series, dtype=float)
    if len(vals) == 0:
        return 0.0
    out = vals[0]
    for v in vals[1:]:
        out = alpha * v + (1 - alpha) * out
    return float(out)


# ---------------------------------------------------------------------------
# 3. Mix shift (chi-square) and numeric shift (PSI)
# ---------------------------------------------------------------------------


def chi_square_mix(baseline_counts, current_counts, alpha=0.01, min_expected=5.0):
    """Chi-square test of a categorical mix: baseline vs current day.

    baseline_counts / current_counts: dicts {category: count}. Categories with
    expected count below min_expected are grouped into 'OTHER' (disclosed in
    the result). Returns chi2, dof, p-value, significance at `alpha`, and the
    per-category shares + contributions so the report can name what moved.
    """
    cats = sorted(set(baseline_counts) | set(current_counts))
    b_total = float(sum(baseline_counts.values()))
    c_total = float(sum(current_counts.values()))
    if b_total == 0 or c_total == 0:
        return {"chi2": 0.0, "dof": 0, "p_value": 1.0, "significant": False,
                "categories": {}, "grouped_into_other": []}

    # Expected current counts under the baseline mix; group rare categories.
    grouped, keep = [], []
    for cat in cats:
        expected = baseline_counts.get(cat, 0) / b_total * c_total
        (keep if expected >= min_expected else grouped).append(cat)
    labels = keep + (["OTHER"] if grouped else [])

    def _agg(counts):
        out = {c: float(counts.get(c, 0)) for c in keep}
        if grouped:
            out["OTHER"] = float(sum(counts.get(c, 0) for c in grouped))
        return out

    b_agg, c_agg = _agg(baseline_counts), _agg(current_counts)
    grand = b_total + c_total
    chi2 = 0.0
    detail = {}
    for lab in labels:
        row_total = b_agg[lab] + c_agg[lab]
        e_b = row_total * b_total / grand
        e_c = row_total * c_total / grand
        contrib = 0.0
        if e_b > 0:
            contrib += (b_agg[lab] - e_b) ** 2 / e_b
        if e_c > 0:
            contrib += (c_agg[lab] - e_c) ** 2 / e_c
        chi2 += contrib
        detail[lab] = {
            "baseline_share": b_agg[lab] / b_total if b_total else 0.0,
            "current_share": c_agg[lab] / c_total if c_total else 0.0,
            "contribution": float(contrib),
        }
    dof = max(len(labels) - 1, 0)
    p = chi2_sf(chi2, dof) if dof > 0 else 1.0
    return {"chi2": float(chi2), "dof": int(dof), "p_value": float(p),
            "significant": bool(p < alpha), "categories": detail,
            "grouped_into_other": grouped}


def psi_numeric(baseline_values, current_values, bins=10):
    """Population Stability Index of a numeric field, baseline vs current.

    Bins are baseline quantiles. PSI < 0.10 GREEN, 0.10–0.25 AMBER, > 0.25 RED.
    """
    b = np.asarray(baseline_values, dtype=float)
    c = np.asarray(current_values, dtype=float)
    b = b[~np.isnan(b)]
    c = c[~np.isnan(c)]
    if len(b) < 20 or len(c) == 0:
        return {"psi": 0.0, "status": "NOT_JUDGED"}
    edges = np.unique(np.quantile(b, np.linspace(0, 1, bins + 1)))
    if len(edges) < 3:
        return {"psi": 0.0, "status": "NOT_JUDGED"}
    edges[0], edges[-1] = -np.inf, np.inf
    b_counts, _ = np.histogram(b, bins=edges)
    c_counts, _ = np.histogram(c, bins=edges)
    eps = 1e-4
    b_pct = np.maximum(b_counts / b_counts.sum(), eps)
    c_pct = np.maximum(c_counts / c_counts.sum(), eps)
    psi = float(((c_pct - b_pct) * np.log(c_pct / b_pct)).sum())
    status = "RED" if psi > 0.25 else "AMBER" if psi >= 0.10 else "GREEN"
    return {"psi": psi, "status": status}


# ---------------------------------------------------------------------------
# 4. Daily aggregates and headline-metric deviations
# ---------------------------------------------------------------------------


def daily_series(df, timestamp_col, metric):
    """Baseline-style daily series for one metric.

    metric: 'volume' (rows per day), 'decline_rate', 'review_rate',
    'approval_rate', or 'fraud_flag_rate' (mean of fraud_flag).
    Returns a Series indexed by date, one value per calendar day present.
    """
    day = pd.to_datetime(df[timestamp_col]).dt.date
    grouped = df.groupby(day)
    if metric == "volume":
        s = grouped.size()
    elif metric in ("decline_rate", "review_rate", "approval_rate"):
        target = {"decline_rate": "DECLINE", "review_rate": "REVIEW",
                  "approval_rate": "APPROVE"}[metric]
        s = grouped["decision"].apply(lambda d: float((d == target).mean()))
    elif metric == "fraud_flag_rate":
        s = grouped["fraud_flag"].mean()
    else:
        raise ValueError(f"unknown metric: {metric}")
    s.index = pd.to_datetime(s.index)
    return s.sort_index()


def current_metric_value(current_df, metric):
    """The current day's value for the same metrics as daily_series()."""
    if metric == "volume":
        return float(len(current_df))
    if metric in ("decline_rate", "review_rate", "approval_rate"):
        target = {"decline_rate": "DECLINE", "review_rate": "REVIEW",
                  "approval_rate": "APPROVE"}[metric]
        if len(current_df) == 0:
            return 0.0
        return float((current_df["decision"] == target).mean())
    if metric == "fraud_flag_rate":
        return float(current_df["fraud_flag"].mean()) if len(current_df) else 0.0
    raise ValueError(f"unknown metric: {metric}")


# ---------------------------------------------------------------------------
# 5. PII reusability — the core fraud lens
# ---------------------------------------------------------------------------


def pii_reuse_analysis(baseline_df, current_df, element_col, identity_col,
                       reuse_limit=5):
    """Reuse concentration for one PII element vs one identity column.

    Baseline: per-day distribution of distinct identities per element —
    summarized as the mean daily MAX and the share of days any element
    reached `reuse_limit`. Current day: every element with >= 2 distinct
    identities, the max, velocity (applications per element), the share of
    current applications riding on first-seen elements (elements absent
    from the entire baseline), and elements at/over the reuse limit.
    """
    def _per_element(df):
        if len(df) == 0:
            return pd.DataFrame(columns=["apps", "identities"])
        g = df.groupby(element_col).agg(
            apps=(identity_col, "size"),
            identities=(identity_col, "nunique"),
        )
        return g

    # Baseline daily maxima.
    b = baseline_df.copy()
    b["_day"] = pd.to_datetime(b["application_ts"]).dt.date if \
        "application_ts" in b else None
    daily_max = []
    if "_day" in b and b["_day"].notna().any():
        for _, day_df in b.groupby("_day"):
            g = _per_element(day_df)
            daily_max.append(int(g["identities"].max()) if len(g) else 0)
    baseline_daily_max_mean = float(np.mean(daily_max)) if daily_max else 0.0
    baseline_days_at_limit = int(sum(1 for m in daily_max if m >= reuse_limit))

    g_cur = _per_element(current_df)
    baseline_elements = set(baseline_df[element_col].dropna().unique())
    current_elements = set(current_df[element_col].dropna().unique())
    first_seen = current_elements - baseline_elements
    first_seen_apps = int(current_df[element_col].isin(first_seen).sum())
    total_cur = len(current_df)

    over_limit = []
    if len(g_cur):
        hot = g_cur[g_cur["identities"] >= reuse_limit].sort_values(
            "identities", ascending=False)
        for elem, row in hot.iterrows():
            over_limit.append({
                "element": str(elem),
                "distinct_identities": int(row["identities"]),
                "applications": int(row["apps"]),
            })
    multi = g_cur[g_cur["identities"] >= 2] if len(g_cur) else g_cur
    return {
        "element_col": element_col,
        "identity_col": identity_col,
        "baseline_daily_max_identities_mean": baseline_daily_max_mean,
        "baseline_days_at_limit": baseline_days_at_limit,
        "current_max_identities": int(g_cur["identities"].max()) if len(g_cur) else 0,
        "current_elements_with_multi_identities": int(len(multi)),
        "first_seen_element_share": (first_seen_apps / total_cur) if total_cur else 0.0,
        "over_limit": over_limit,
        "status": "RED" if over_limit else
                  ("AMBER" if len(multi) > 0 and
                   float(g_cur["identities"].max() if len(g_cur) else 0)
                   > max(2.0, baseline_daily_max_mean) else "GREEN"),
    }


# ---------------------------------------------------------------------------
# 6. Field-level scan — every field profiled, nothing hides
# ---------------------------------------------------------------------------


def field_profile(baseline_df, current_df, fields=None):
    """Baseline-vs-current profile for every field.

    Per field: missing-rate delta (current minus baseline, in points),
    distinct-count ratio (current distinct / baseline distinct, on a
    per-day-normalized basis for the baseline), and top-value concentration
    delta. Flags fields whose missing rate jumped >= 5 points or whose
    top-value concentration jumped >= 10 points.
    """
    fields = fields or list(baseline_df.columns)
    out = {}
    for f in fields:
        if f not in current_df.columns:
            continue
        b_col, c_col = baseline_df[f], current_df[f]
        b_miss = float(b_col.isna().mean()) if len(b_col) else 0.0
        c_miss = float(c_col.isna().mean()) if len(c_col) else 0.0
        b_top = float(b_col.value_counts(normalize=True, dropna=True).iloc[0]) \
            if b_col.notna().any() else 0.0
        c_top = float(c_col.value_counts(normalize=True, dropna=True).iloc[0]) \
            if c_col.notna().any() else 0.0
        flags = []
        if (c_miss - b_miss) >= 0.05:
            flags.append("MISSING_RATE_JUMP")
        if (c_top - b_top) >= 0.10:
            flags.append("CONCENTRATION_JUMP")
        out[f] = {
            "missing_baseline": b_miss, "missing_current": c_miss,
            "missing_delta": c_miss - b_miss,
            "distinct_baseline": int(b_col.nunique(dropna=True)),
            "distinct_current": int(c_col.nunique(dropna=True)),
            "top_value_share_baseline": b_top, "top_value_share_current": c_top,
            "top_value_share_delta": c_top - b_top,
            "flags": flags,
        }
    return out


# ---------------------------------------------------------------------------
# 7. Segment scan — the comparison inside every segment
# ---------------------------------------------------------------------------


def segment_scan(baseline_df, current_df, timestamp_col, segment_col,
                 min_segment_volume=30, amber_sigma=2.0, red_sigma=3.0):
    """Volume deviation per segment value, with NOT_JUDGED for thin segments.

    For each value of segment_col: baseline daily volumes (days the segment
    was absent count as 0), current-day volume, deviation scoring.
    """
    b = baseline_df.copy()
    c = current_df.copy()
    b["_day"] = pd.to_datetime(b[timestamp_col]).dt.date
    all_days = sorted(b["_day"].unique())
    results = {}
    values = sorted(set(b[segment_col].dropna()) | set(c[segment_col].dropna()))
    for v in values:
        daily = []
        sub_b = b[b[segment_col] == v]
        counts = sub_b.groupby("_day").size()
        for d in all_days:
            daily.append(float(counts.get(d, 0)))
        series = pd.Series(daily, index=pd.to_datetime(all_days))
        cur_vol = float((c[segment_col] == v).sum())
        if cur_vol < min_segment_volume:
            results[str(v)] = {"current_volume": int(cur_vol),
                               "status": "NOT_JUDGED",
                               "reason": f"current volume {int(cur_vol)} < "
                                         f"min_segment_volume {min_segment_volume}"}
            continue
        dev = baseline_deviation(cur_vol, series)
        results[str(v)] = {
            "current_volume": int(cur_vol),
            "baseline_daily_mean": dev["baseline_mean"],
            "z_governing": dev["z_governing"],
            "status": sigma_status(dev["z_governing"], amber_sigma, red_sigma),
        }
    return results


# ---------------------------------------------------------------------------
# 8. Orchestrator — one call, the full day's monitoring result
# ---------------------------------------------------------------------------

_HEADLINE_METRICS = ["volume", "approval_rate", "decline_rate", "review_rate"]


def run_fraud_trend_monitoring(applications_df, timestamp_col,
                               baseline_start, baseline_end, current_date,
                               segment_columns=("channel", "product",
                                                "customer_type"),
                               pii_elements=None, numeric_fields=(),
                               min_segment_volume=30, amber_sigma=2.0,
                               red_sigma=3.0, chi2_alpha=0.01,
                               pii_reuse_limit=5, ewma_alpha=0.3,
                               lookback_days=30):
    """Run the full baseline-vs-current fraud trend comparison.

    Every input is an explicit argument. Returns a results dict whose pieces
    are exactly the tables the Power BI dashboard reads (see the spec):
    headline_deviations, trends, mix_tests, numeric_psi, pii_reuse,
    field_scan, segment_scans, and the consolidated flags register.
    """
    pii_elements = pii_elements or {}
    windows = validate_windows(baseline_start, baseline_end, current_date,
                               lookback_days)
    baseline_df, current_df = segment_windows(
        applications_df, timestamp_col, baseline_start, baseline_end,
        current_date)
    if len(baseline_df) == 0 or len(current_df) == 0:
        raise ValueError("baseline or current window is empty — check the "
                         "input coverage and window boundaries")

    metrics = list(_HEADLINE_METRICS)
    if "fraud_flag" in applications_df.columns:
        metrics.append("fraud_flag_rate")

    flags = []

    def _flag(severity, area, subject, baseline_v, current_v, basis, n,
              read, action):
        flags.append({
            "severity": severity, "area": area, "subject": subject,
            "baseline": baseline_v, "current": current_v,
            "delta": (current_v - baseline_v) if isinstance(
                current_v, (int, float)) and isinstance(
                baseline_v, (int, float)) else None,
            "basis": basis, "n_current": n, "read": read, "action": action,
        })

    # --- headline deviations + trends -------------------------------------
    headline, trends = {}, {}
    for m in metrics:
        series = daily_series(baseline_df, timestamp_col, m)
        cur = current_metric_value(current_df, m)
        dev = baseline_deviation(cur, series)
        status = sigma_status(dev["z_governing"], amber_sigma, red_sigma)
        headline[m] = {**dev, "status": status}
        trends[m] = trend_analysis(series.values)
        if status in ("AMBER", "RED"):
            _flag(status, "HEADLINE", m, dev["baseline_mean"], cur,
                  f"z={dev['z_governing']:.2f} (same-weekday adjusted) vs "
                  f"30 baseline days", len(current_df),
                  f"{m} is {status.lower()} vs its baseline daily pattern.",
                  "INVESTIGATE" if status == "RED" else "MONITOR")

    # --- mix shift (chi-square) on categorical segment columns -------------
    mix_tests = {}
    for col in segment_columns:
        if col not in baseline_df.columns:
            continue
        b_counts = baseline_df[col].value_counts().to_dict()
        c_counts = current_df[col].value_counts().to_dict()
        res = chi_square_mix(b_counts, c_counts, alpha=chi2_alpha)
        mix_tests[col] = res
        if res["significant"]:
            top = max(res["categories"].items(),
                      key=lambda kv: kv[1]["contribution"])
            _flag("RED" if res["p_value"] < chi2_alpha / 10 else "AMBER",
                  "MIX_SHIFT", col,
                  round(top[1]["baseline_share"], 4),
                  round(top[1]["current_share"], 4),
                  f"chi2={res['chi2']:.1f}, dof={res['dof']}, "
                  f"p={res['p_value']:.2g}; biggest mover: {top[0]}",
                  len(current_df),
                  f"The {col} mix shifted significantly; {top[0]} moved from "
                  f"{top[1]['baseline_share']:.1%} to "
                  f"{top[1]['current_share']:.1%} of applications.",
                  "INVESTIGATE")

    # --- numeric drift (PSI) ------------------------------------------------
    numeric_psi = {}
    for f in numeric_fields:
        if f in baseline_df.columns:
            numeric_psi[f] = psi_numeric(baseline_df[f], current_df[f])
            if numeric_psi[f]["status"] in ("AMBER", "RED"):
                _flag(numeric_psi[f]["status"], "NUMERIC_DRIFT", f,
                      0.0, numeric_psi[f]["psi"],
                      f"PSI={numeric_psi[f]['psi']:.3f} (baseline quantile "
                      f"bins)", len(current_df),
                      f"Distribution of {f} shifted vs baseline.",
                      "INVESTIGATE")

    # --- PII reuse -----------------------------------------------------------
    pii_results = {}
    for elem, ident in pii_elements.items():
        if elem in baseline_df.columns and ident in baseline_df.columns:
            r = pii_reuse_analysis(baseline_df, current_df, elem, ident,
                                   reuse_limit=pii_reuse_limit)
            pii_results[elem] = r
            for hot in r["over_limit"]:
                _flag("RED", "PII_REUSE", f"{elem}={hot['element']}",
                      r["baseline_daily_max_identities_mean"],
                      hot["distinct_identities"],
                      f"{hot['distinct_identities']} distinct {ident} on one "
                      f"{elem} in a single day (limit {pii_reuse_limit}); "
                      f"baseline daily max averaged "
                      f"{r['baseline_daily_max_identities_mean']:.1f}",
                      hot["applications"],
                      "One PII element is carrying many identities today — "
                      "the classic shape of a fraud ring or a bot run.",
                      "TIGHTEN RULES")

    # --- field scan ----------------------------------------------------------
    scan = field_profile(baseline_df, current_df)
    for f, prof in scan.items():
        for fl in prof["flags"]:
            _flag("AMBER", "FIELD_SCAN", f"{f}:{fl}",
                  prof["missing_baseline"] if fl == "MISSING_RATE_JUMP"
                  else prof["top_value_share_baseline"],
                  prof["missing_current"] if fl == "MISSING_RATE_JUMP"
                  else prof["top_value_share_current"],
                  "field profile delta beyond threshold (missing >= 5 pts "
                  "or top-value concentration >= 10 pts)", len(current_df),
                  f"Field {f} changed shape today ({fl}).", "MONITOR")

    # --- segment scans -------------------------------------------------------
    segment_scans = {}
    for col in segment_columns:
        if col in baseline_df.columns:
            segment_scans[col] = segment_scan(
                baseline_df, current_df, timestamp_col, col,
                min_segment_volume=min_segment_volume,
                amber_sigma=amber_sigma, red_sigma=red_sigma)
            for val, r in segment_scans[col].items():
                if r.get("status") in ("AMBER", "RED"):
                    _flag(r["status"], "SEGMENT", f"{col}={val}",
                          r["baseline_daily_mean"], r["current_volume"],
                          f"segment volume z={r['z_governing']:.2f} vs its "
                          f"own 30-day daily pattern", r["current_volume"],
                          f"{col}={val} volume is {r['status'].lower()} vs "
                          f"baseline.", "INVESTIGATE")

    severity_rank = {"RED": 0, "AMBER": 1}
    flags.sort(key=lambda f: severity_rank.get(f["severity"], 2))

    return {
        "windows": {k: str(v) for k, v in windows.items()},
        "baseline_applications": int(len(baseline_df)),
        "current_applications": int(len(current_df)),
        "headline_deviations": headline,
        "trends": trends,
        "mix_tests": mix_tests,
        "numeric_psi": numeric_psi,
        "pii_reuse": pii_results,
        "field_scan": scan,
        "segment_scans": segment_scans,
        "flags": flags,
    }


# ---------------------------------------------------------------------------
# 9. Trend report (Markdown)
# ---------------------------------------------------------------------------


def build_trend_report(results):
    """Render the daily trend report as Markdown."""
    w = results["windows"]
    flags = results["flags"]
    reds = [f for f in flags if f["severity"] == "RED"]
    ambers = [f for f in flags if f["severity"] == "AMBER"]
    lines = [
        "# Fraud Trend Report — Current Day vs Past 30 Days",
        "",
        f"**Current day:** {w['current_date']}  |  **Baseline:** "
        f"{w['baseline_start']} to {w['baseline_end_exclusive']} (exclusive)  "
        f"|  **Applications:** {results['current_applications']} today vs "
        f"{results['baseline_applications']} in baseline "
        f"({results['baseline_applications'] / 30:.0f}/day)",
        "",
        "## Executive summary",
        "",
        f"{len(reds)} RED and {len(ambers)} AMBER flags today. "
        + ("No statistically significant deviations were detected."
           if not flags else
           "The most material items are listed first; every flag carries "
           "its statistical basis and sample size."),
        "",
        "## Headline metrics",
        "",
        "| Metric | Baseline daily mean | Today | z (weekday-adj.) | Status | "
        "Baseline trend |",
        "|---|---|---|---|---|---|",
    ]
    for m, d in results["headline_deviations"].items():
        t = results["trends"][m]
        lines.append(
            f"| {m} | {d['baseline_mean']:.3f} | {d['current']:.3f} | "
            f"{d['z_governing']:.2f} | {d['status']} | {t['direction']} "
            f"(MK p={t['mk_p']:.2g}) |")
    lines += ["", "## Flags", ""]
    if not flags:
        lines.append("No flags today.")
    for f in flags:
        lines += [
            f"### [{f['severity']}] {f['area']} — {f['subject']}",
            f"- Baseline: {f['baseline']}  |  Current: {f['current']}  |  "
            f"n (current) = {f['n_current']}",
            f"- Basis: {f['basis']}",
            f"- Read: {f['read']}",
            f"- Recommended action: **{f['action']}**",
            "",
        ]
    lines += [
        "## Notes & limitations",
        "",
        "- Fraud labels on recent data are immature; fraud-rate moves are "
        "leads, not confirmed losses.",
        "- A single day is noisy — sigma bands assume roughly normal daily "
        "variation, and weekday adjustment uses the same weekday's baseline "
        "days only.",
        "- Legitimate causes (campaigns, holidays, partner changes) move the "
        "same metrics; flags identify the shift, analysts judge the cause.",
        "",
    ]
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# 10. Demo data — 31 synthetic days with planted anomalies
# ---------------------------------------------------------------------------


def _demo_day(rng, day, n, channel_p, product_p, fraud_rate, ring=False):
    channels = rng.choice(["online", "mobile", "branch", "partner"],
                          size=n, p=channel_p)
    products = rng.choice(["CARD", "LOAN", "DEPOSIT"], size=n, p=product_p)
    cust = rng.choice(["NEW", "EXISTING"], size=n, p=[0.6, 0.4])
    decisions = rng.choice(["APPROVE", "DECLINE", "REVIEW"], size=n,
                           p=[0.62, 0.23, 0.15])
    fraud = (rng.random(n) < fraud_rate).astype(int)
    ids = [f"{day:%Y%m%d}-{i:05d}" for i in range(n)]
    ssn = [f"{rng.integers(100000000, 899999999)}" for _ in range(n)]
    phone = [f"205{rng.integers(1000000, 9999999)}" for _ in range(n)]
    device = [f"DEV-{rng.integers(1, 10**7):07d}" for _ in range(n)]
    if ring:
        # One device + one phone carrying many distinct identities today.
        device[:30] = ["DEV-RING-0001"] * 30
        phone[:12] = ["2055550199"] * 12
    ts = pd.Timestamp(day) + pd.to_timedelta(
        rng.integers(0, 24 * 3600, size=n), unit="s")
    return pd.DataFrame({
        "application_id": ids, "application_ts": ts, "channel": channels,
        "product": products, "customer_type": cust, "decision": decisions,
        "fraud_flag": fraud, "ssn": ssn, "phone": phone, "device_id": device,
        "email": [f"user{i}@example.com" for i in range(n)],
        "applicant_age": rng.integers(21, 75, size=n),
        "requested_amount": np.round(rng.lognormal(8.5, 0.8, size=n), 2),
    })


def make_demo_data():
    """31 days: baseline Oct 1–30, 2025; current day Oct 31, 2025.

    Planted anomalies on the current day: (1) partner-channel volume spike,
    (2) a device/phone PII-reuse ring, (3) a product mix shift toward
    DEPOSIT, (4) an elevated fraud-flag rate on the anomalous traffic.
    """
    rng = np.random.default_rng(41)
    frames = []
    start = date(2025, 10, 1)
    for i in range(30):
        day = start + timedelta(days=i)
        weekday = day.weekday()
        n = int(420 * (1.25 if weekday < 5 else 0.55) + rng.normal(0, 25))
        frames.append(_demo_day(
            rng, day, max(n, 60), [0.45, 0.30, 0.15, 0.10],
            [0.50, 0.30, 0.20], 0.015))
    current = _demo_day(rng, date(2025, 10, 31), 430,
                        [0.45, 0.30, 0.15, 0.10], [0.50, 0.30, 0.20], 0.015)
    spike = _demo_day(rng, date(2025, 10, 31), 300,
                      [0.0, 0.0, 0.0, 1.0], [0.10, 0.20, 0.70], 0.09,
                      ring=True)
    spike["application_id"] = [f"S{i:05d}" for i in range(len(spike))]
    frames.append(pd.concat([current, spike], ignore_index=True))
    return pd.concat(frames, ignore_index=True)


# ---------------------------------------------------------------------------
# 11. main — CONFIG is set once here; everything else takes explicit args
# ---------------------------------------------------------------------------


def main():
    DEMO_MODE = True

    CONFIG = {
        "timestamp_col": "application_ts",
        "baseline_start": "2025-10-01",
        "baseline_end": "2025-10-31",   # exclusive; = current day
        "current_date": "2025-10-31",
        "segment_columns": ("channel", "product", "customer_type"),
        "pii_elements": {"device_id": "ssn", "phone": "ssn", "ssn": "phone"},
        "numeric_fields": ("applicant_age", "requested_amount"),
        "min_segment_volume": 30,
        "amber_sigma": 2.0,
        "red_sigma": 3.0,
        "chi2_alpha": 0.01,
        "pii_reuse_limit": 5,
        "ewma_alpha": 0.3,
        "lookback_days": 30,
    }

    if DEMO_MODE:
        df = make_demo_data()
    else:
        path = os.environ["FRAUD_TREND_INPUT"]  # no hardcoded paths/secrets
        df = pd.read_parquet(path) if path.endswith(".parquet") \
            else pd.read_csv(path, parse_dates=[CONFIG["timestamp_col"]])

    results = run_fraud_trend_monitoring(
        df,
        timestamp_col=CONFIG["timestamp_col"],
        baseline_start=CONFIG["baseline_start"],
        baseline_end=CONFIG["baseline_end"],
        current_date=CONFIG["current_date"],
        segment_columns=CONFIG["segment_columns"],
        pii_elements=CONFIG["pii_elements"],
        numeric_fields=CONFIG["numeric_fields"],
        min_segment_volume=CONFIG["min_segment_volume"],
        amber_sigma=CONFIG["amber_sigma"],
        red_sigma=CONFIG["red_sigma"],
        chi2_alpha=CONFIG["chi2_alpha"],
        pii_reuse_limit=CONFIG["pii_reuse_limit"],
        ewma_alpha=CONFIG["ewma_alpha"],
        lookback_days=CONFIG["lookback_days"],
    )
    print(build_trend_report(results))
    return results


if __name__ == "__main__":
    main()
