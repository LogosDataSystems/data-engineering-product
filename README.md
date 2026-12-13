# Logos Data Systems — Data Engineering & Analytics Library

**Logos Data Systems** is a technology solutions company specializing in
Data Engineering, Business Intelligence, Cloud Data Modernization, and
Artificial Intelligence. *We empower businesses to transform complex data
into intelligent, actionable insights.*

This repository is our open-source delivery library: **14 production-style
modules** across four series — cloud data migration, a JSON-to-Silver data
integration engine, fraud & risk analytics, and a complete model monitoring
program — plus **2 Power BI dashboard specifications** that turn the
monitoring outputs into leadership-ready reporting.

## What's inside

| Series | Folder | Modules |
|---|---|---|
| Data Migration | `data_migration/` | Hive → Azure migration (full reload) |
| Data Integration | `DataEngineer/jsonmodule/` | Metadata-driven JSON → Silver Delta engine (parse, schema policies, DQ, quarantine, idempotent merge) |
| Fraud & Risk Analytics | `Data&Analytics/Banking/` | Rule set development; account-opening rule set (development + enhancement); fraud trend monitoring |
| Model Monitoring | `DataGovernance/Model_Monitoring/` | PSI, ROC AUC, distribution charts, score stability (CSI), calibration, data quality, segment monitoring, program reporting |

## Module index

| # | File | Description |
|---|------|-------------|
| 1 | `data_migration/hive_to_azure_migration.py` | **Data Migration, Script 1 — Hive → Azure.** Reads a Hive table + metadata, lands Parquet + metadata JSON in Azure Blob as a replayable staging area, then creates the Delta table in Azure Data Lake and loads it, with row-count validation. Entry point: `migrate_hive_table_to_azure(spark, schema_name, table_name)`; whole-schema helper `migrate_schema_to_azure()`. |
| 2 | `Data&Analytics/Banking/rule_set_development.py` | **Rule Set Development.** Statistical profiling (quantile binning, lift, Information Value) + greedy rule selection under a hard 2% false-positive-rate budget, with a GBT model as the ML benchmark; held-out evaluation reports confusion matrix, precision, recall, F1, FPR, specificity, MCC and lift. Entry point: `develop_rule_set(df, target_column)` — the target column is an explicit argument, never hidden config. |
| 3 | `Data&Analytics/Banking/Fraud/account_opening_rule_set.py` | **Account Opening Rule Set (development).** Segments one historical source into train / out-of-time (OOT) windows by explicit timeframe boundaries; profiles features and greedily selects rules under a 2% FPR budget; tiers rules DENY / REVIEW / APPROVE by fraud rate; per-rule capture, FPR and decline/review contribution (contributions sum exactly to the strategy rates); GBT benchmark on OOT; Markdown model-risk report with a leadership executive summary; post-deployment performance monitoring with friction / leakage / decay alerts. |
| 4 | `Data&Analytics/Banking/Fraud/account_opening_rule_set_enhancement.py` | **Account Opening Rule Set (enhancement).** Baseline-first lifecycle for an existing rule set: score the current set, diagnose every rule (unique capture, tier fit, OOT stability), then REMOVE / RETUNE / RETIER / ADD — every change gated by an OOT comparison (capture must rise, or hold while friction falls; FPR budget enforced). Full change log including rejected changes, before/after enhancement report, and a rollback appendix with the prior rule set as JSON. Imports the development module's cores — keep the two files together. |
| 5 | `Data&Analytics/Banking/Fraud/fraud_trend_monitoring.py` | **Fraud Trend Monitoring.** Compares the current day against a 30-day baseline: weekday-adjusted control-chart z-scores, Mann-Kendall trend tests, chi-square mix-shift tests that name the category that moved, PSI on numeric fields, a PII-reusability lens (distinct identities per element, first-seen share, over-limit elements named), a field-level scan of every column, and per-segment deviation scoring (thin segments report NOT_JUDGED). Statistical cores are pure functions with no scipy dependency. Companion spec: `fraud_trend_power_bi_spec.md`. |
| 6 | `DataGovernance/Model_Monitoring/psi_monitoring.py` | **PSI Monitoring.** Quarterly Population Stability Index per input field vs an out-of-time baseline; numeric fields binned on OOT deciles, categoricals on OOT categories with unseen values in an `__OTHER__` bucket. PSI < 0.10 STABLE, 0.10–0.25 MODERATE, ≥ 0.25 SIGNIFICANT. |
| 7 | `DataGovernance/Model_Monitoring/roc_auc_monitoring.py` | **ROC AUC Monitoring.** Per-score ROC AUC + PR AUC by application month × cumulative months-on-book bad windows (`mob_0`…`mob_19`), plus Gini, KS and bad rate, computed with scikit-learn on month cohorts collected from Spark. |
| 8 | `DataGovernance/Model_Monitoring/distribution_charts.py` | **Distribution Charts.** Percentile-bin distribution tables per score (overall and per month): score range, population, bads/goods, bad rate, fraud share, cumulative fraud capture, good-to-bad ratios — bin 1 = riskiest. Optional PNG charts and Delta save. |
| 9 | `DataGovernance/Model_Monitoring/score_stability_monitoring.py` | **Score Stability (CSI).** Characteristic Stability Index on the score itself, score-band migration, and decision rates by band — baseline vs production, GREEN / AMBER / RED with alerts. |
| 10 | `DataGovernance/Model_Monitoring/calibration_monitoring.py` | **Calibration Monitoring.** Expected vs actual bad rate by score band (ratio RAG bands) plus a vintage table (cohort month × months-on-book, immature cells marked rather than judged). |
| 11 | `DataGovernance/Model_Monitoring/data_quality_monitoring.py` | **Data Quality Monitoring.** Per-feature missing-rate delta, out-of-range values, and new categories — production vs baseline. |
| 12 | `DataGovernance/Model_Monitoring/segment_monitoring.py` | **Segment Monitoring.** Per-segment AUC / PR AUC, bad-rate ratio, and decision mix vs baseline; thin segments report NOT_JUDGED. |
| 13 | `DataGovernance/Model_Monitoring/monitoring_report.py` | **Monitoring Program Report.** Builds the program-level report over the other activities' results — executive summary, status table, attribution guidance, and an overall posture recommendation (CONTINUE / WATCH / FIX DATA FIRST / RETRAIN) — plus the 12-item inputs checklist (`list_inputs()`). Companion spec: `power_bi_dashboard_spec.md`. |
| 14 | `DataEngineer/jsonmodule/json_to_silver_engine.py` | **JSON-to-Silver Engine.** The processing core of the Logos Data Systems JSON-to-Silver platform: file manifest with checksum identity + state machine, parsing for every JSON form (object, array, NDJSON, multiline; malformed captured with locators), schema inference + drift classification with STRICT / RESCUE / EVOLVE policies, flattening and safe array handling (child tables; two arrays are never exploded together), field mappings with recorded cast failures, record-level DQ rules, deterministic deduplication, and FULL_REFRESH / APPEND / INCREMENTAL_MERGE publication cores. Idempotent by design — replaying a published file changes nothing. Thin Spark/Delta wrappers included for Databricks. |

## Design principles

- **Explicit arguments, always.** Every key input — target column, score
  fields, timeframe boundaries, thresholds, FPR budgets — is a visible
  function argument set once in `main()`'s CONFIG. Nothing material hides
  in global config.
- **Pure, testable cores.** The statistics (rule metrics, PSI, AUC tables,
  chi-square, Mann-Kendall, PII reuse) are pure functions on plain data,
  separately testable without a Spark cluster; Spark appears only at the
  data-loading edge where a module needs it.
- **Baseline vs current, with a verdict.** Monitoring modules compare a
  defined baseline against production and return GREEN / AMBER / RED
  statuses with alerts — and say NOT_JUDGED when the data is too thin to
  judge, instead of silently passing.
- **DEMO_MODE everywhere.** Every module ships a synthetic-data demo with
  a deliberately planted problem, so each alert path demonstrably fires
  before the module ever touches real data.
- **No hardcoded secrets.** Configuration comes from environment variables
  (and Azure Key Vault via Databricks secret scopes where applicable).

## Platform assumptions

- **Migration:** Azure Databricks + ADLS Gen2 + Delta Lake; a `spark`
  session is assumed, with a local-session fallback.
- **Analytics & monitoring:** pandas-based cores (scikit-learn where a
  module says so), designed to run on data collected from Spark, a
  warehouse, or flat files.
- Modules are syntax-validated (`py_compile`) and their pure cores are
  functional-tested; they have not been executed against a live production
  cluster, so smoke-test in dev before production use.

## Notes

- This library was refocused in November 2026: an earlier set of 27
  root-level service-category modules was removed from the repository
  (commit `aa410f0`) to concentrate on migration, fraud analytics, and
  model monitoring. The removed files remain available in git history.
- Website: [logosdatasystems.com](https://logosdatasystems.com) ·
  GitHub: [github.com/LogosDataSystems](https://github.com/LogosDataSystems)
