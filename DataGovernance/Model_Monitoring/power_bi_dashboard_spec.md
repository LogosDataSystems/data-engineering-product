# Power BI Dashboard — Model Monitoring Program: Build Specification

The dashboard reads the SAME monitoring tables the activity modules write
and the program report (monitoring_report.py) summarizes, over one shared
data model — so dashboard, report and alerts can never disagree.

## 1. Data model

**Fact tables** (one row per measurement, all keyed by ModelKey + PeriodKey):

| Table | Grain | Key columns |
|---|---|---|
| `fact_metric_result` | model × period × activity × metric | MetricName, MetricValue, Status (GREEN/AMBER/RED), BaselineValue |
| `fact_auc_result` | model × period × score × app month × MOB | RocAuc, PrAuc, Gini, Ks, BadRate |
| `fact_psi_detail` | model × period × feature × bin | BinMin, BinMax, BaselinePct, CurrentPct, PsiContribution |
| `fact_distribution_bin` | model × period × score × percentile bin | ScoreMin, ScoreMax, Population, Bads, BadRate, CumBadCapturePct |
| `fact_calibration_band` | model × period × score × band | ExpectedBadRate, ActualBadRate, Ratio, Status |
| `fact_dq_check` | model × period × feature × check | CheckType (missing/oor/newcat), Value, Status |
| `fact_segment_metric` | model × period × segment × score | Volume, BadRate, RocAuc, ApprovalRate, DeclineRate, ReviewRate, Status |
| `fact_alert` | model × period × alert | Activity, Severity, AlertText, FirstSeenPeriod |

**Dimensions:** `dim_model` (ModelKey, ModelName, Version, Owner, Tier),
`dim_period` (PeriodKey, Month, Quarter, Year, IsMature flag from the label
maturity window), `dim_segment` (SegmentType, SegmentValue),
`dim_activity` (ActivityKey, ActivityName).

Star schema: every fact joins to dim_model, dim_period; segment facts also
join dim_segment; psi/dq facts carry Feature as a degenerate dimension.

## 2. Core DAX measures

- `Overall Status` — worst Status across activities for the selected
  model/period (RED > AMBER > GREEN), returned as text for conditional
  formatting.
- `Alert Count` — COUNTROWS(fact_alert) for the selection.
- `AUC (latest mature)` — RocAuc from fact_auc_result at the max MOB for
  the latest period where dim_period[IsMature] = TRUE.
- `AUC Decay` — AUC (latest mature) minus the same measure on the baseline
  period.
- `Max PSI` / `Max CSI` — MAX of PsiContribution totals per feature/score.
- `Calibration Ratio (overall)` — SUM(ActualBads) / SUM(ExpectedBads) from
  fact_calibration_band weighted by band volume.
- `Approval Rate`, `Decline Rate`, `Review Rate` — from fact_segment_metric
  rolled up, or decision facts where present.

## 3. Pages

1. **Executive Overview** — model health tiles (Overall Status per model),
   alert count + top-5 alerts table, AUC and PSI trend lines (12 periods),
   status heat strip (activity × period). Audience: leadership.
2. **Performance** — ROC AUC / PR AUC heatmap (app month × MOB), Gini/KS
   trend, bad-rate trend; slicers: model, score, period. Audience: model
   risk + data science.
3. **Stability** — PSI heatmap (feature × period) with drill to bin detail
   (baseline vs current %), CSI trend per score with 0.10 / 0.25 reference
   lines, band-migration stacked bars (baseline vs selected period).
4. **Distribution & Calibration** — distribution bin table + bad-rate bars
   with cumulative capture line; calibration expected-vs-actual bars per
   band with ratio conditional formatting; vintage bad-rate matrix
   (cohort × MOB).
5. **Segments & Data Quality** — segment table (volume, bad rate, AUC,
   decision rates, status) with conditional formatting; DQ check matrix
   (feature × check) and the offending-feature trend.

## 4. Refresh, security, alerting

- **Refresh:** scheduled daily after the monitoring jobs land their Delta
  tables (dataset in Import mode for facts under ~50M rows; DirectQuery
  on fact_auc_result if it outgrows that).
- **Row-level security:** roles by model owner team and by audience
  (Leadership sees all models' overview; segment detail restricted to the
  owning team where policy requires).
- **Alerts:** Power BI data alerts on `Alert Count` (RED severity) per
  model + a Power Automate flow emailing the model owner and Model Risk
  when any activity flips to RED; the same flow posts the program report
  link.
- **Filters that must exist on every page:** Model, Period (with the
  IsMature flag visible — immature periods are labeled PROVISIONAL),
  Score, Segment.

## 5. Build order

1. Land the activity modules' Delta outputs with the column names above.
2. Build dims from the model inventory + calendar; load facts.
3. Add measures (§2), then pages in order 1 → 5.
4. Validate: pick one period and tie every tile back to the program
   report for that period — numbers must match exactly before publish.
