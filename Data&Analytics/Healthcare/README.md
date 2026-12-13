# Healthcare Data Analytics

Industry analytics modules for healthcare, developed by the Logos Data Systems Healthcare
Data Analytics team (`/da-healthcare`).

## Scope
- Claims denial and revenue-cycle analytics
- Payment-integrity / claims-accuracy rule creation
- Readmission, length-of-stay, and population-health analytics
- Provider outlier monitoring
- Cost-per-patient and service-line profitability dashboards

## Standards
Explicit function arguments set once in `main()` from CONFIG, documented code, pure-core
functions with functional tests, DEMO_MODE with seeded data, no hardcoded credentials
(env vars / Key Vault references only). PHI protected before analysis.

Part of the [Logos Data Systems](https://logosdatasystems.com) open library.
