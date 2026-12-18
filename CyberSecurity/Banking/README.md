# Cyber Security — Banking

Owned by the Logos **/cs-banking** team (independent cyber security function;
can block production release on security grounds).

Scope: security verification for Banking & Financial Services data platforms — architecture
review, IAM/access review, encryption and tokenization verification,
vulnerability assessment, threat modeling, incident readiness, audit
evidence. Regulations: PCI DSS, GLBA Safeguards, FFIEC guidance, BSA/AML system access, core-banking and payments security, fraud-system tamper resistance, SOC 2 evidence.

Standards: explicit arguments, documented code, pure-core tests, DEMO_MODE,
no hardcoded secrets. Nothing is pushed here without Praneeth's go-ahead.
Shared proof assets: PII protection suite (`DataEngineer/piimodule/`),
Kafka ingestion (`DataEngineer/kafkamodule/`), model monitoring
(`DataGovernance/Model_Monitoring/`).
