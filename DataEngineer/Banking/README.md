# Banking Data Engineering

Industry data engineering modules for banking and financial services, developed by the
Logos Data Systems Banking Data Engineering team (`/de-banking`).

## Scope
- Real-time transaction ingestion to Bronze/Silver/Gold lakehouse
- Core-banking conversion/migration with reconciliation gates and sign-off
- Customer 360 / golden-record platform with PII tokenization
- AML/fraud feature pipelines feeding monitoring models
- Regulatory reporting data marts

Shared platform modules live alongside this folder: `../jsonmodule/`, `../kafkamodule/`,
`../piimodule/`, `../DataMigration/`.

## Standards
Explicit function arguments set once in `main()` from CONFIG, documented code, pure-core
functions with functional tests, DEMO_MODE with seeded data, no hardcoded credentials
(env vars / Key Vault references only).

Part of the [Logos Data Systems](https://logosdatasystems.com) open library.
