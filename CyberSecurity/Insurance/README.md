# Cyber Security — Insurance

Owned by the Logos **/cs-insurance** team (independent cyber security function;
can block production release on security grounds).

Scope: security verification for Insurance data platforms — architecture
review, IAM/access review, encryption and tokenization verification,
vulnerability assessment, threat modeling, incident readiness, audit
evidence. Regulations: NAIC Insurance Data Security Model Law, state DOI cybersecurity requirements, policyholder PII protection, TPA/third-party risk, claims-system access controls.

Standards: explicit arguments, documented code, pure-core tests, DEMO_MODE,
no hardcoded secrets. Nothing is pushed here without Praneeth's go-ahead.
Shared proof assets: PII protection suite (`DataEngineer/piimodule/`),
Kafka ingestion (`DataEngineer/kafkamodule/`), model monitoring
(`DataGovernance/Model_Monitoring/`).
