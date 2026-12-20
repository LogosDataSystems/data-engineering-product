# Logos AI Data Engineering Studio — Backend (v3)

A Logos Data Systems product. Six product areas: PySpark Generator, Pipeline Generator, SQL Generator, Data Quality, Optimization Engine, Monitoring & Lineage — over a Connector Registry with a common Connect · Discover · Read · Validate · Transform interface.

Server layer for the AI Enterprise Data Engineering Studio. The frontend
space (wizard, six product areas, connector registry UI, guardrails) already
exists; this backend is what it will call once deployed.

**Status: complete local build. Not deployed. No hosting chosen, no cost incurred.**

## What is real today (runs locally, tested)

- **FastAPI app** (`app/main.py`) with routers: health/catalog, connections
  (CRUD + test), metadata discovery, pipelines (CRUD, recommend-architecture,
  map-schema, generate, generate.zip, validate, execute-dry-run), executions,
  lineage, optimization report. Interactive docs at `/docs`.
- **Connector Registry** implementing the Common Pipeline Interface
  (connect / discover / read / validate / transform capability declarations)
  with adapters for SQL Server, PostgreSQL, Oracle, Snowflake, BigQuery, S3,
  ADLS Gen2, Kafka, Databricks/Delta, CSV and Parquet files. Each adapter
  declares its connection-form schema (including which fields are secret
  references) and capability flags (read/write/CDC/streaming).
- **Real driver code, lazy imports**: pyodbc, psycopg2, oracledb,
  snowflake-connector, google-cloud-bigquery, boto3, azure-storage,
  confluent-kafka. If a driver is not installed or the system is unreachable,
  the API returns an honest structured status (`driver_not_installed`,
  `unreachable`, `invalid_config`) — never fake success.
- **CSV/Parquet file adapter works fully locally**: real metadata discovery
  (header, inferred types, nullability, row count) from an actual file.
- **Secrets layer**: secret *references* only (`env:NAME`, `keyvault:name`,
  `aws-sm:id`) behind one resolver interface (env, Azure Key Vault, AWS
  Secrets Manager). Raw credential values are rejected by the API (422),
  never stored, logged, returned, or sent to any LLM.
- **14 agents** with typed input/output models: deterministic rule-based
  implementations for discovery/connectivity delegation, schema mapping
  (type conversions + warnings), architecture recommendation
  (ETL/ELT/Streaming/Hybrid with reasoning), PySpark/SQL/orchestration code
  generation, DQ rule generation, code review/optimization, testing,
  deployment instructions. LLM-backed path sits behind an interface whose
  default implementation raises `LLMNotConfiguredError` — no fake AI output;
  outputs are labelled `rule_based` vs `llm`.
- **Code generation service** mirroring the frontend contract: `pipeline.py`
  (explicit arguments, logging, retries, watermark/CDC, merge, DQ,
  reconciliation, CDC control-total guardrail), `transformation.sql`
  (dialect-aware DDL/MERGE/SCD), orchestration for Airflow, Databricks, ADF,
  **AWS Glue and Prefect**, `lineage-evidence.md`,
  `optimization-report.md` (labelled approximate cost),
  `secure-workspace-checklist.md` for Azure destinations, config, tests,
  README — plus static validation (Python `compile()` + credential scan)
  and a ZIP download endpoint.
- **Execution/monitoring model** (SQLAlchemy; SQLite default,
  PostgreSQL-ready): executions with source/destination, timestamps, record
  counts, DQ score, status, error; column-level lineage records; audit log.
- **Auth**: API-key middleware + RBAC (admin/engineer/viewer) enforced per
  endpoint; audit log table.
- **Docker**: `Dockerfile` + `docker-compose.yml` (API + PostgreSQL) for
  local use.

## Honest scope — what needs deployment / network / credentials

| Capability | Local build | Needs |
|---|---|---|
| Wizard-facing APIs, generation, validation, ZIP | ✅ real | — |
| CSV/Parquet discovery | ✅ real | — |
| DB/warehouse/cloud test-connection + discovery | real code, honest errors | driver installed + network reachability + credentials (secret refs) |
| Pipeline execution | dry-run validation only, labelled `local_dry_run`, counts null | Spark/Databricks/Glue runtime to run generated code |
| Monitoring | data model + history API real | orchestrator/runtime reporting real results |
| LLM agents | interface + explicit not-configured stub | LLM provider + API key decision |
| Auth | API keys + RBAC | production IdP (SSO/OIDC) before real deployment |
| Hosting | none (local only) | hosting decision + budget approval |

Nothing here claims integration testing against real systems. Generated code
is compile-validated and credential-scanned; it has not run against a real
SQL Server/Snowflake/Kafka until someone deploys it with access.

## Run locally

```bash
cd ~/workspace/ai-de-studio-backend
python3 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
cp .env.example .env   # optional; defaults work for local dev
.venv/bin/uvicorn app.main:app --reload --port 8000
# http://localhost:8000/health   http://localhost:8000/docs
```

With `STUDIO_API_KEYS` set (see `.env.example`), send `X-API-Key: dev-admin-key`
etc. With no keys and `STUDIO_ENV=local`, the API is open for local dev only.

Docker (local): `docker compose up --build` → API on :8000, PostgreSQL on :5432.

## Tests

```bash
.venv/bin/python -m pytest tests/ -q
```

Covers registry/form schemas, secret-reference handling, CSV discovery on a
generated sample, schema mapping, architecture recommendation, generation +
compile validation for all five orchestrators, guardrails, and API endpoints
(auth/RBAC, raw-secret rejection, generate/ZIP/validate, execute/lineage).

## Project layout

```
app/
  main.py            FastAPI entry point
  config.py          env-based settings (no hardcoded credentials)
  db.py  models.py   SQLAlchemy (SQLite default, PostgreSQL-ready)
  schemas.py         API request/response models
  auth.py            API-key + RBAC dependency
  execution.py       execution engine interface + local dry-run executor
  connectors/        registry, base interface, adapters, secrets layer
  agents/            14 agents, generation service, validation
  routers/           health, connections, metadata, pipelines, monitoring
tests/               pytest suite
Dockerfile  docker-compose.yml  .env.example  requirements*.txt
```

## Decisions still owned by Praneeth

1. **Hosting** — where this runs (own machine, cloud VM, Azure/AWS) and budget.
2. **LLM provider + key** — to turn rule-based agents into LLM-backed ones.
3. **First real systems** — which source/destination to connect first
   (drivers + network + secret references), and Logos product vs standalone.
