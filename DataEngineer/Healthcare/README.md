# Healthcare Data Engineering

Industry data engineering modules for healthcare, developed by the Logos Data Systems
Healthcare Data Engineering team (`/de-healthcare`).

## Scope
- Claims ingestion platform (837/835 EDI) to governed lakehouse
- EHR/FHIR integration and clinical data harmonization
- PHI discovery, masking/tokenization, de-identification pipelines
- Member/provider MDM and eligibility reconciliation
- Risk-adjustment (HCC) data pipelines with audit trails

Shared platform modules live alongside this folder: `../jsonmodule/`, `../kafkamodule/`,
`../piimodule/`, `../DataMigration/`.

## Standards
Explicit function arguments set once in `main()` from CONFIG, documented code, pure-core
functions with functional tests, DEMO_MODE with seeded data, no hardcoded credentials
(env vars / Key Vault references only). PHI protected before use.

Part of the [Logos Data Systems](https://logosdatasystems.com) open library.
