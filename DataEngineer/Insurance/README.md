# Insurance Data Engineering

Industry data engineering modules for insurance, developed by the Logos Data Systems
Insurance Data Engineering team (`/de-insurance`).

## Scope
- Policy/claims/billing ingestion to lakehouse with earned-premium marts
- Guidewire/Duck Creek conversion and migration with reconciliation sign-off
- Claims document/image ingestion (unstructured to AI-ready)
- Telematics and third-party data integration
- Actuarial data pipelines with lineage

Shared platform modules live alongside this folder: `../jsonmodule/`, `../kafkamodule/`,
`../piimodule/`, `../DataMigration/`.

## Standards
Explicit function arguments set once in `main()` from CONFIG, documented code, pure-core
functions with functional tests, DEMO_MODE with seeded data, no hardcoded credentials
(env vars / Key Vault references only).

Part of the [Logos Data Systems](https://logosdatasystems.com) open library.
