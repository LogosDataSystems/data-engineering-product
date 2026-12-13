# Insurance Data Governance & Model Governance

Industry governance modules for insurance, developed by the Logos Data Systems Insurance
Data Governance team (`/dg-insurance`) — an independent governance function.

## Scope
- State DOI and NAIC model-law / AI-bulletin governance
- Unfair-discrimination testing of rating and underwriting variables
- Rate-filing reproducibility and data lineage
- SIU false-positive governance
- Model inventory, validation, approval, and monitoring evidence

Shared monitoring modules live alongside this folder: `../Model_Monitoring/`.

## Standards
Explicit function arguments set once in `main()` from CONFIG, documented code, pure-core
functions with functional tests, DEMO_MODE with seeded data, no hardcoded credentials
(env vars / Key Vault references only). Governance never fabricates compliance evidence.

Part of the [Logos Data Systems](https://logosdatasystems.com) open library.
