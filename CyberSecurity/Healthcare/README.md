# Cyber Security — Healthcare

Owned by the Logos **/cs-healthcare** team (independent cyber security function;
can block production release on security grounds).

Scope: security verification for Healthcare data platforms — architecture
review, IAM/access review, encryption and tokenization verification,
vulnerability assessment, threat modeling, incident readiness, audit
evidence. Regulations: HIPAA Security Rule, PHI breach prevention/notification, HITRUST alignment, ransomware resilience, medical-device/IoMT data risk, minimum-necessary access.

Standards: explicit arguments, documented code, pure-core tests, DEMO_MODE,
no hardcoded secrets. Nothing is pushed here without Praneeth's go-ahead.
Shared proof assets: PII protection suite (`DataEngineer/piimodule/`),
Kafka ingestion (`DataEngineer/kafkamodule/`), model monitoring
(`DataGovernance/Model_Monitoring/`).
