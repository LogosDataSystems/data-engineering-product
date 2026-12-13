# Power BI Dashboard Spec — Fraud Trend Monitoring (Module 41 companion)

**Source system:** `fraud_trend_monitoring.py` — run daily after the application
feed lands. Each run compares the just-closed day against the trailing
30-day baseline and writes the shared tables below. The dashboard reads
ONLY these tables (never raw application data), so the numbers on the page
always tie to the Python statistics and the Markdown trend report.

## Shared tables (star schema)

**Fact tables**
- `fact_headline_daily` — one row per day × metric: metric, date, value,
  baseline_mean, baseline_std, z_overall, z_same_weekday, z_governing,
  status (GREEN/AMBER/RED), baseline trend direction, Mann-Kendall p.
  (Written for the current day each run; baseline days appended once.)
- `fact_segment_daily` — one row per day × segment column × segment value:
  volume, baseline_daily_mean, z_governing, status / NOT_JUDGED.
- `fact_mix_test` — one row per run × categorical column × category:
  baseline_share, current_share, chi2 contribution; run-level chi2, dof,
  p-value, significant flag.
- `fact_pii_reuse` — one row per run × element: element value (hashed in
  the warehouse; clear value only in the restricted analyst view),
  distinct_identities, applications, baseline_daily_max_mean, over-limit
  flag.
- `fact_field_scan` — one row per run × field: missing baseline/current,
  distinct counts, top-value shares, scan flags.
- `fact_alert_register` — the flags[] array from each run: severity, area,
  subject, baseline, current, delta, basis, n_current, read,
  recommended_action, plus workflow columns (owner, status, disposition)
  maintained by the fraud team.

**Dimensions**
- `dim_date` (date, weekday, is_current_day), `dim_segment`
  (segment_column, segment_value), `dim_metric`.

## Pages

1. **Daily scorecard** — KPI cards for volume, approval / decline / review
   rates, fraud-flag rate: today's value vs the baseline band
   (mean ± 2σ / ± 3σ shown as a band visual), z-governing, status color.
   Conditional formatting driven by `fact_headline_daily[status]`.
2. **Trend lines** — 31-day line per metric with control bands
   (baseline mean, ±2σ, ±3σ as constant lines), flagged days as markers,
   Mann-Kendall direction + p in the subtitle. Weekday toggle switches the
   band to same-weekday baselines.
3. **Segment heatmap** — matrix: rows = segment value (channel, product,
   customer type), columns = day, color = z_governing diverging scale,
   grey = NOT_JUDGED. Drill-through to the day's applications summary.
4. **PII reuse** — table of over-limit elements (analyst-restricted page,
   RLS below), velocity outliers (applications per element), first-seen
   element share trend, many-to-one linkage list (one phone → many SSNs).
5. **Alert register** — every flag from `fact_alert_register`, filterable
   by severity / area / date, with owner + disposition workflow columns
   and an aging measure (days open).

## Key DAX measures

- `Z Governing = MAX(fact_headline_daily[z_governing])`
- `Status Icon = SWITCH(SELECTEDVALUE(fact_headline_daily[status]), "RED", "🔴", "AMBER", "🟡", "🟢")`
- `Delta vs Baseline = [Current Value] - [Baseline Mean]`
- `Open RED Alerts = CALCULATE(COUNTROWS(fact_alert_register), fact_alert_register[severity]="RED", fact_alert_register[status]="OPEN")`
- `First-Seen Share = AVERAGE(fact_pii_reuse[first_seen_element_share])` (element-level rows excluded via filter)

## Refresh, security, alerting

- **Refresh:** scheduled daily, 30 minutes after the monitoring job's SLA;
  the dashboard shows the run timestamp from `fact_alert_register`.
  No intraday refresh — the statistics are defined on closed days.
- **RLS:** Page 4 (PII reuse) restricted to the fraud-analyst security
  group; element values hashed for all other roles. Leadership sees
  counts and severities, never raw PII elements.
- **Alerts:** Power BI data-driven alert on `Open RED Alerts` > 0, plus
  the job itself fails loudly if either window is empty (a missing feed
  must never render as a quiet day).
- **Tie-out:** before first publish, dashboard totals for one historical
  day are reconciled against `build_trend_report()` output for the same
  day; both read the same results dict, so any mismatch is a modelling
  bug, not a data difference.
