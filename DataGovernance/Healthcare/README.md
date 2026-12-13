# Healthcare Data Governance & Model Governance

Industry governance modules for healthcare, developed by the Logos Data Systems Healthcare
Data Governance team (`/dg-healthcare`) — an independent governance function.

## Scope
- HIPAA/HITECH privacy and security governance, PHI minimum-necessary
- De-identification governance and certification
- AI-denial governance with clinician review
- CMS program rules (risk adjustment/HCC, quality measures)
- Model inventory, validation, approval, and monitoring evidence

Shared monitoring modules live alongside this folder: `../Model_Monitoring/`.

## Standards
Explicit function arguments set once in `main()` from CONFIG, documented code, pure-core
functions with functional tests, DEMO_MODE with seeded data, no hardcoded credentials
(env vars / Key Vault references only). Governance never fabricates compliance evidence.

Part of the [Logos Data Systems](https://logosdatasystems.com) open library.
