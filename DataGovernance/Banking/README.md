# Banking Data Governance & Model Governance

Industry governance modules for banking and financial services, developed by the Logos Data
Systems Banking Data Governance team (`/dg-banking`) — an independent governance function.

## Scope
- Model risk management aligned to SR 11-7 / OCC guidance
- Fair-lending explainability and adverse-action reason codes
- BSA/AML, KYC/CDD, GLBA, PCI DSS governance
- Model inventory, validation, approval, and monitoring evidence
- Data lineage, quality, classification, and access governance

Shared monitoring modules live alongside this folder: `../Model_Monitoring/`.

## Standards
Explicit function arguments set once in `main()` from CONFIG, documented code, pure-core
functions with functional tests, DEMO_MODE with seeded data, no hardcoded credentials
(env vars / Key Vault references only). Governance never fabricates compliance evidence.

Part of the [Logos Data Systems](https://logosdatasystems.com) open library.
