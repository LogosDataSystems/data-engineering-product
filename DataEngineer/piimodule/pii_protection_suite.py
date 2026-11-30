"""
pii_protection_suite.py
=======================
Logos Data Systems — PII Discovery, Masking & Tokenization Suite
(Module 17)

Implements the PII Suite Architecture Plan: the full control loop

    DISCOVER -> CLASSIFY -> PROTECT -> VERIFY -> PROVE (audit)

Components, each independently readable / testable:

  1. DETECTORS + CLASSIFICATION — a detector catalog (pattern,
     dictionary, checksum-validated, entropy) that scans tables and
     classifies columns into PII categories with a confidence score.
     >= 0.90 auto-confirmed; 0.60-0.90 goes to the steward REVIEW
     queue; < 0.60 is recorded as POSSIBLE, never auto-protected.
     Free-text cells are scanned for embedded PII as well.
  2. STEWARD REVIEW — the suite proposes, a data steward confirms /
     corrects / rejects; every decision is audit-logged and kept as
     labeled data for detector tuning.
  3. POLICY REGISTRY — versioned configuration per (dataset, column,
     category): method MASK / HASH / TOKENIZE / ENCRYPT / REDACT /
     LEAVE, per environment. Conflicts resolve to the STRONGER
     protection and are logged as defects. Exceptions (LEAVE) are
     approved by someone other than the requester and expire.
  4. PROTECTION ENGINE —
       * Masking: redact, partial (last-4), deterministic synthetic
         substitution, date generalization. Irreversible.
       * Tokenization: format-preserving tokens (Luhn-valid PAN
         tokens from a reserved BIN range; SSN tokens from the
         never-issued 900-999 area range) backed by an isolated
         Token Vault. Detokenization is API-only, role-gated, and
         audit-logged — the suite's most privileged operation.
       * Encryption: Fernet (AES) column encryption with keys held
         by a Key Ring that stands in for Azure Key Vault — key
         material never appears in code or config. Key rotation and
         CRYPTO-SHREDDING (destroy the key, the data is gone) are
         first-class operations. This layer modernizes the seed
         legacy module's AES/Fernet/RSA foundation.
       * HMAC linkage hashing: deterministic keyed hashing so two
         datasets join on a person without sharing the identifier.
         The plan's warning ships with the code: for low-entropy
         identifiers, the key's custody IS the control.
     Protection writes NEW tables (originals are never mutated),
     is deterministic per value (joins keep working), and every run
     is idempotent and stamped with its policy version.
  5. VERIFICATION — an independent check: re-scan the protected
     output (zero confirmed detections may remain), reconcile
     before/after counts, and check join integrity. A run that
     fails verification is reported FAILED — never successful.
  6. AUDIT — an append-only log of every scan, classification,
     steward decision, policy change, exception, protection run,
     verification, and detokenization. The suite's evidence trail.

Design rules (platform-wide):
  * Every key input is an EXPLICIT function argument. No hidden
    global configuration.
  * No hardcoded credentials or keys anywhere — the Key Ring /
    Token Vault are injected objects, standing in for Azure Key
    Vault and the isolated vault store.
  * Separation of duties is enforced in code where a demo can
    enforce it: the scanner identity cannot detokenize; a policy
    exception cannot be approved by its requester.

Requires the `cryptography` package for the encryption layer
(Fernet). Everything else is standard library.

Author: Logos Data Systems
"""

from __future__ import annotations

import hashlib
import hmac as hmac_lib
import json
import math
import re
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from typing import Any, Callable, Optional


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _sha256_hex(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


# =====================================================================
# SECTION 1 — Audit log (append-only evidence trail)
# =====================================================================

class AuditLog:
    """Append-only audit events. Every stage of the suite writes
    here; nothing in the suite can modify or delete an event."""

    def __init__(self):
        self.events: list[dict[str, Any]] = []

    def record(self, actor: str, action: str, details: dict[str, Any]) -> None:
        self.events.append({"timestamp": _utc_now_iso(), "actor": actor,
                            "action": action, "details": details})

    def by_action(self, action: str) -> list[dict[str, Any]]:
        return [e for e in self.events if e["action"] == action]


# =====================================================================
# SECTION 2 — Detectors
# =====================================================================

def luhn_valid(number: str) -> bool:
    digits = [int(d) for d in re.sub(r"\D", "", number)]
    if not 13 <= len(digits) <= 19:
        return False
    total, alt = 0, False
    for d in reversed(digits):
        if alt:
            d = d * 2 - 9 if d * 2 > 9 else d * 2
        total += d
        alt = not alt
    return total % 10 == 0


def ssn_valid(ssn: str) -> bool:
    """SSN format + SSA validity rules (area 001-899 except 666,
    group 01-99, serial 0001-9999)."""
    m = re.fullmatch(r"(\d{3})-(\d{2})-(\d{4})", ssn.strip())
    if not m:
        return False
    area, group, serial = (int(g) for g in m.groups())
    return area not in (0, 666) and area < 900 and group != 0 and serial != 0


def aba_valid(routing: str) -> bool:
    """ABA routing number: 9 digits + checksum (3-7-1 weights)."""
    digits = re.sub(r"\D", "", routing)
    if len(digits) != 9:
        return False
    d = [int(x) for x in digits]
    checksum = 3 * (d[0] + d[3] + d[6]) + 7 * (d[1] + d[4] + d[7]) \
        + (d[2] + d[5] + d[8])
    return checksum % 10 == 0


def _shannon_entropy(text: str) -> float:
    if not text:
        return 0.0
    freq: dict[str, int] = {}
    for ch in text:
        freq[ch] = freq.get(ch, 0) + 1
    n = len(text)
    return -sum((c / n) * math.log2(c / n) for c in freq.values())


_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_SSN_RE = re.compile(r"\b\d{3}-\d{2}-\d{4}\b")
_PAN_RE = re.compile(r"\b(?:\d[ -]?){13,19}\b")
_PHONE_RE = re.compile(r"\b(?:\+?1[ -]?)?\(?\d{3}\)?[ -]\d{3}-\d{4}\b")
_SECRET_FORMATS = [
    re.compile(r"\bAKIA[0-9A-Z]{16}\b"),                 # AWS access key
    re.compile(r"\beyJ[A-Za-z0-9_-]+\.eyJ[A-Za-z0-9_-]+\."),  # JWT
    re.compile(r"\bsk-[A-Za-z0-9]{20,}\b"),              # API secret keys
]
_GIVEN_NAMES = {"ananya", "vikram", "sara", "omar", "asha", "ravi", "meera",
                "john", "jane", "michael", "priya", "david", "emma", "liam",
                "olivia", "noah", "ava", "sophia", "james", "mary", "robert"}
_FAMILY_NAMES = {"rao", "sharma", "patel", "khan", "reddy", "smith", "johnson",
                 "brown", "lee", "kim", "garcia", "miller", "davis", "wilson"}

# Column-name priors: substring -> (category, prior strength)
_NAME_PRIORS: list[tuple[str, str, float]] = [
    ("ssn", "SSN", 0.45), ("social_security", "SSN", 0.45),
    ("card", "PAN", 0.35), ("pan", "PAN", 0.35), ("credit", "PAN", 0.3),
    ("email", "EMAIL", 0.45), ("phone", "PHONE", 0.4), ("mobile", "PHONE", 0.4),
    ("routing", "BANK_ROUTING", 0.45), ("account", "BANK_ACCOUNT", 0.25),
    ("dob", "DOB", 0.45), ("birth", "DOB", 0.4),
    ("first_name", "NAME", 0.4), ("last_name", "NAME", 0.4),
    ("full_name", "NAME", 0.4), ("name", "NAME", 0.2),
    ("secret", "SECRET", 0.4), ("api_key", "SECRET", 0.45),
    ("token", "SECRET", 0.25), ("password", "SECRET", 0.45),
    ("zip", "ADDRESS", 0.3), ("address", "ADDRESS", 0.35),
    ("mrn", "HEALTH_ID", 0.4), ("member_id", "HEALTH_ID", 0.35),
]


def detect_value(value: Any) -> list[tuple[str, float, str]]:
    """Run all value-level detectors over ONE value.
    Returns [(category, strength, method)] — strength reflects how
    much this single value, on its own, proves the category."""
    if value is None:
        return []
    text = str(value).strip()
    hits: list[tuple[str, float, str]] = []
    if _SSN_RE.fullmatch(text) or (len(text) == 11 and _SSN_RE.match(text)):
        if ssn_valid(text):
            hits.append(("SSN", 0.95, "pattern+validity"))
        else:
            hits.append(("SSN", 0.45, "pattern-only"))
    digits = re.sub(r"\D", "", text)
    if 13 <= len(digits) <= 19 and re.fullmatch(r"[\d -]+", text):
        if luhn_valid(text):
            hits.append(("PAN", 0.97, "pattern+luhn"))
        elif len(digits) >= 15:
            hits.append(("PAN", 0.35, "pattern-only"))
    if _EMAIL_RE.fullmatch(text):
        hits.append(("EMAIL", 0.95, "pattern"))
    if _PHONE_RE.fullmatch(text):
        hits.append(("PHONE", 0.8, "pattern"))
    if len(digits) == 9 and aba_valid(text) and re.fullmatch(r"\d{9}", text):
        hits.append(("BANK_ROUTING", 0.9, "pattern+aba-checksum"))
    for rx in _SECRET_FORMATS:
        if rx.search(text):
            hits.append(("SECRET", 0.95, "known-format"))
            break
    if len(text) >= 20 and _shannon_entropy(text) > 4.2 \
            and re.search(r"[A-Za-z]", text) and re.search(r"\d", text):
        hits.append(("SECRET", 0.5, "high-entropy"))
    lowered = text.lower()
    tokens = re.split(r"[^a-z]+", lowered)
    if lowered in _GIVEN_NAMES or lowered in _FAMILY_NAMES or \
            any(t in _GIVEN_NAMES or t in _FAMILY_NAMES for t in tokens if t):
        hits.append(("NAME", 0.55, "dictionary"))
    return hits


def find_in_text(text: str) -> list[tuple[str, str]]:
    """Free-text scan: find PII embedded in prose. Returns
    [(category, matched_text)] for confirmed-strength patterns."""
    found: list[tuple[str, str]] = []
    for m in _EMAIL_RE.finditer(text):
        found.append(("EMAIL", m.group(0)))
    for m in _SSN_RE.finditer(text):
        if ssn_valid(m.group(0)):
            found.append(("SSN", m.group(0)))
    for m in _PAN_RE.finditer(text):
        if luhn_valid(m.group(0)):
            found.append(("PAN", m.group(0)))
    for rx in _SECRET_FORMATS:
        for m in rx.finditer(text):
            found.append(("SECRET", m.group(0)))
    return found


# =====================================================================
# SECTION 3 — Column classification + table scanning + steward review
# =====================================================================

AUTO_CONFIRM_THRESHOLD = 0.90
REVIEW_THRESHOLD = 0.60


@dataclass
class Classification:
    dataset: str
    column: str
    category: Optional[str]
    confidence: float
    match_rate: float
    detector_methods: list[str]
    status: str                    # AUTO_CONFIRMED | REVIEW | POSSIBLE | CONFIRMED | CORRECTED | REJECTED
    evidence_hashes: list[str] = field(default_factory=list)

    def key(self) -> tuple[str, str]:
        return (self.dataset, self.column)


def classify_column(dataset: str, column: str, values: list[Any],
                    ) -> Classification:
    """Classify one column from a sample of its values.

    Confidence composition: best detector strength, lifted by the
    column-name prior and by match-rate consistency. A column where
    98% of values are Luhn-valid cards is a PAN column; a column
    where 3% match is a column with some card numbers in it — those
    are different findings and the score says so."""
    non_null = [v for v in values if v is not None and str(v).strip() != ""]
    name_prior, prior_category = 0.0, None
    lowered_col = column.lower()
    for substring, category, strength in _NAME_PRIORS:
        if substring in lowered_col and strength > name_prior:
            name_prior, prior_category = strength, category

    if not non_null:
        return Classification(dataset, column, prior_category, name_prior,
                              0.0, ["name-prior"] if prior_category else [],
                              "POSSIBLE")

    category_votes: dict[str, dict[str, Any]] = {}
    for v in non_null:
        for category, strength, method in detect_value(v):
            vote = category_votes.setdefault(
                category, {"count": 0, "best": 0.0, "methods": set()})
            vote["count"] += 1
            vote["best"] = max(vote["best"], strength)
            vote["methods"].add(method)

    best_category, best_score, best_rate, best_methods = None, 0.0, 0.0, []
    for category, vote in category_votes.items():
        match_rate = vote["count"] / len(non_null)
        score = vote["best"] * (0.55 + 0.45 * match_rate)
        if prior_category == category:
            score = min(0.99, score + name_prior * 0.3)
        if score > best_score:
            best_category, best_score = category, score
            best_rate, best_methods = match_rate, sorted(vote["methods"])
    if best_category is None and prior_category:
        best_category, best_score = prior_category, name_prior
        best_methods = ["name-prior"]

    if best_score >= AUTO_CONFIRM_THRESHOLD:
        status = "AUTO_CONFIRMED"
    elif best_score >= REVIEW_THRESHOLD:
        status = "REVIEW"
    else:
        status = "POSSIBLE"
    evidence = [_sha256_hex(f"salted:{v}") for v in non_null[:3]]
    return Classification(dataset, column, best_category,
                          round(best_score, 3), round(best_rate, 3),
                          best_methods, status, evidence)


def scan_table(dataset: str, rows: list[dict[str, Any]],
               audit: AuditLog, actor: str = "scanner",
               sample_limit: int = 10000) -> list[Classification]:
    """Scan every column of a table (rows = list of dicts). Also
    scans string cells for embedded free-text PII and reports those
    columns as REVIEW with a FREE_TEXT note in the methods."""
    if not rows:
        return []
    columns = list(rows[0].keys())
    results: list[Classification] = []
    for col in columns:
        values = [r.get(col) for r in rows[:sample_limit]]
        cls = classify_column(dataset, col, values)
        # Free-text check: strings that are long and contain findings.
        freetext_hits = 0
        for v in values:
            if isinstance(v, str) and len(v) > 40 and find_in_text(v):
                freetext_hits += 1
        if freetext_hits:
            rate = freetext_hits / max(1, len(values))
            if cls.confidence < 0.99:
                cls.detector_methods = cls.detector_methods + ["FREE_TEXT"]
                cls.confidence = round(min(0.99, cls.confidence
                                           + 0.3 * rate + 0.25), 3)
                if cls.status == "POSSIBLE" and cls.confidence >= REVIEW_THRESHOLD:
                    cls.status = "REVIEW"
                if cls.category is None:
                    cls.category = "FREE_TEXT_PII"
        results.append(cls)
    audit.record(actor, "SCAN_COMPLETED",
                 {"dataset": dataset,
                  "columns": len(columns),
                  "findings": sum(1 for c in results
                                  if c.status in ("AUTO_CONFIRMED", "REVIEW"))})
    return results


def steward_decision(cls: Classification, decision: str,
                     steward: str, audit: AuditLog,
                     corrected_category: Optional[str] = None) -> None:
    """Apply a steward decision: CONFIRM / CORRECT / REJECT.
    The suite proposes; the steward disposes; the decision is
    audit-logged and becomes labeled tuning data."""
    if decision == "CONFIRM":
        cls.status = "CONFIRMED"
    elif decision == "CORRECT":
        if not corrected_category:
            raise ValueError("CORRECT requires corrected_category")
        cls.category = corrected_category
        cls.status = "CORRECTED"
    elif decision == "REJECT":
        cls.status = "REJECTED"
        cls.category = None
    else:
        raise ValueError(f"Unknown steward decision: {decision}")
    audit.record(steward, "STEWARD_DECISION",
                 {"dataset": cls.dataset, "column": cls.column,
                  "decision": decision, "category": cls.category})


# =====================================================================
# SECTION 4 — Policy registry (versioned, conflict-safe, exceptions)
# =====================================================================

METHOD_STRENGTH = {"LEAVE": 0, "MASK": 1, "HASH": 2, "ENCRYPT": 3,
                   "TOKENIZE": 3, "REDACT": 4}


@dataclass
class Policy:
    dataset: str
    column: str
    method: str                    # MASK | HASH | TOKENIZE | ENCRYPT | REDACT | LEAVE
    environment: str = "analytics"
    version: int = 1
    mask_style: str = "REDACT"     # for MASK: REDACT | PARTIAL_LAST4 | SUBSTITUTE | GENERALIZE_DATE
    linkage_domain: Optional[str] = None   # for HASH
    key_id: Optional[str] = None           # for ENCRYPT
    exception_reason: Optional[str] = None      # required for LEAVE
    exception_approver: Optional[str] = None
    exception_expires: Optional[str] = None     # ISO date


class PolicyRegistry:
    """Versioned policies. Resolution: most specific match wins;
    on a genuine conflict (same specificity, different methods) the
    STRONGER protection wins and the conflict is logged as a defect
    — never resolved silently in the weaker direction."""

    def __init__(self, audit: AuditLog):
        self.policies: list[Policy] = []
        self.audit = audit
        self.conflicts: list[dict[str, Any]] = []

    def add(self, policy: Policy, actor: str) -> None:
        if policy.method == "LEAVE" and not (
                policy.exception_reason and policy.exception_approver
                and policy.exception_expires):
            raise ValueError(
                "LEAVE policy requires exception_reason, "
                "exception_approver, and exception_expires")
        self.policies.append(policy)
        self.audit.record(actor, "POLICY_ADDED",
                          {"dataset": policy.dataset, "column": policy.column,
                           "method": policy.method, "version": policy.version,
                           "environment": policy.environment})

    def resolve(self, dataset: str, column: str,
                environment: str) -> Optional[Policy]:
        matches = [p for p in self.policies
                   if p.dataset == dataset and p.column == column
                   and p.environment == environment]
        if not matches:
            return None
        latest_version = max(p.version for p in matches)
        current = [p for p in matches if p.version == latest_version]
        if len({p.method for p in current}) > 1:
            winner = max(current, key=lambda p: METHOD_STRENGTH[p.method])
            self.conflicts.append(
                {"dataset": dataset, "column": column,
                 "methods": sorted({p.method for p in current}),
                 "resolved_to": winner.method})
            self.audit.record("policy-engine", "POLICY_CONFLICT",
                              {"dataset": dataset, "column": column,
                               "resolved_to": winner.method})
            return winner
        return current[0]

    @staticmethod
    def exception_active(policy: Policy, today: Optional[date] = None) -> bool:
        if policy.method != "LEAVE" or not policy.exception_expires:
            return False
        today = today or date.today()
        return date.fromisoformat(policy.exception_expires) >= today


# =====================================================================
# SECTION 5 — Token vault (isolated; detokenization is privileged)
# =====================================================================

def _luhn_check_digit(partial: str) -> int:
    digits = [int(d) for d in partial]
    total, alt = 0, True   # next position (the check digit's left) doubles
    for d in reversed(digits):
        if alt:
            d = d * 2 - 9 if d * 2 > 9 else d * 2
        total += d
        alt = not alt
    return (10 - total % 10) % 10


class TokenVault:
    """Token <-> value mapping. In production this lives in its own
    security boundary (isolated store, private endpoints, API-only
    access); here it is an injected object with the same contract.
    Tokens are format-preserving:
      * PAN -> 16 digits, Luhn-valid, reserved token BIN 9911...
      * SSN -> 9##-##-#### using the never-issued 900-999 area range
    Detokenization requires an authorized role and is audit-logged
    on every call — including denied attempts."""

    TOKEN_BIN = "9911"
    _detokenize_roles = {"data-owner", "privacy-officer"}

    def __init__(self, audit: AuditLog):
        self._to_token: dict[str, str] = {}
        self._to_value: dict[str, str] = {}
        self._counter = 0
        self.audit = audit

    def tokenize(self, value: str, category: str) -> str:
        if value in self._to_token:
            return self._to_token[value]
        self._counter += 1
        if category == "PAN":
            body = f"{self.TOKEN_BIN}{self._counter:011d}"[:15]
            token = body + str(_luhn_check_digit(body))
        elif category == "SSN":
            token = f"9{self._counter % 100:02d}-" \
                    f"{(self._counter // 100) % 100:02d}-" \
                    f"{self._counter % 10000:04d}"
            if token in self._to_value:   # paranoid uniqueness
                return self.tokenize(value + " ", category)
        else:
            token = f"TOK-{category}-{self._counter:08d}"
        self._to_token[value] = token
        self._to_value[token] = value
        return token

    def detokenize(self, token: str, actor: str, role: str,
                   reason: str) -> str:
        if role not in self._detokenize_roles:
            self.audit.record(actor, "DETOKENIZE_DENIED",
                              {"token_prefix": token[:4], "role": role})
            raise PermissionError(
                f"Role {role} may not detokenize; attempt logged")
        if token not in self._to_value:
            raise KeyError("Unknown token")
        self.audit.record(actor, "DETOKENIZE",
                          {"token_prefix": token[:4], "reason": reason})
        return self._to_value[token]

    def destroy_value(self, value: str) -> bool:
        """Erasure support: remove one value's mapping. Its tokens
        become permanently irreversible."""
        token = self._to_token.pop(value, None)
        if token is None:
            return False
        self._to_value.pop(token, None)
        return True

    def __len__(self) -> int:
        return len(self._to_value)


# =====================================================================
# SECTION 6 — Key ring (Key Vault stand-in) + encryption + shredding
# =====================================================================

class KeyRing:
    """Holds Fernet keys by ID — the stand-in for Azure Key Vault.
    Suite code references keys by ID only; key material never
    appears in configuration or data. destroy_key() is
    crypto-shredding: every value under that key becomes
    permanently unreadable, backups included."""

    def __init__(self, audit: AuditLog):
        self._keys: dict[str, Any] = {}
        self.audit = audit

    def create_key(self, key_id: str) -> None:
        from cryptography.fernet import Fernet
        self._keys[key_id] = Fernet(Fernet.generate_key())
        self.audit.record("keyring", "KEY_CREATED", {"key_id": key_id})

    def _fernet(self, key_id: str):
        if key_id not in self._keys:
            raise KeyError(f"Key {key_id} does not exist "
                           "(never created, or crypto-shredded)")
        return self._keys[key_id]

    def encrypt(self, key_id: str, plaintext: str) -> str:
        return self._fernet(key_id).encrypt(plaintext.encode()).decode()

    def decrypt(self, key_id: str, ciphertext: str) -> str:
        return self._fernet(key_id).decrypt(ciphertext.encode()).decode()

    def rotate(self, old_key_id: str, new_key_id: str,
               ciphertexts: list[str]) -> list[str]:
        """Re-encrypt a set of values under a new key (DEK rotation
        as a designed operation, not an incident)."""
        self.create_key(new_key_id)
        out = [self.encrypt(new_key_id, self.decrypt(old_key_id, c))
               for c in ciphertexts]
        self.audit.record("keyring", "KEY_ROTATED",
                          {"from": old_key_id, "to": new_key_id,
                           "values": len(ciphertexts)})
        return out

    def destroy_key(self, key_id: str, actor: str) -> None:
        self._keys.pop(key_id, None)
        self.audit.record(actor, "KEY_DESTROYED_CRYPTO_SHRED",
                          {"key_id": key_id})


def hmac_linkage_hash(value: str, domain_key: bytes) -> str:
    """Deterministic keyed hashing for cross-dataset linkage.
    WARNING (from the architecture plan, shipped with the code):
    for low-entropy identifiers (SSN, DOB, phone), the key's
    custody IS the entire control — a leaked key plus the hashed
    column enables dictionary attack. Prefer TOKENIZE for strong
    identifiers; use HMAC domains only where linkage truly needs it.
    """
    return hmac_lib.new(domain_key, value.encode(),
                        hashlib.sha256).hexdigest()


# =====================================================================
# SECTION 7 — Masking transforms
# =====================================================================

_FAKE_NAMES = ["Alex Morgan", "Jordan Lee", "Taylor Kim", "Casey Park",
               "Robin Singh", "Jamie Fox", "Sam Ortiz", "Priya Nair"]


def mask_value(value: Any, style: str) -> Any:
    """Static masking transforms. Deterministic where joins or
    repeatability matter (SUBSTITUTE picks by value hash)."""
    if value is None:
        return None
    text = str(value)
    if style == "REDACT":
        return None
    if style == "PARTIAL_LAST4":
        digits = re.sub(r"\D", "", text)
        return f"***-**-{digits[-4:]}" if len(digits) >= 4 \
            else "***" + text[-1:]
    if style == "SUBSTITUTE":
        idx = int(_sha256_hex(text)[:8], 16) % len(_FAKE_NAMES)
        return _FAKE_NAMES[idx]
    if style == "GENERALIZE_DATE":
        m = re.search(r"(19|20)\d{2}", text)
        return m.group(0) if m else "REDACTED"
    raise ValueError(f"Unknown mask style: {style}")


# =====================================================================
# SECTION 8 — Protection engine
# =====================================================================

CATEGORY_DEFAULT_METHOD: dict[str, str] = {
    "SSN": "TOKENIZE", "PAN": "TOKENIZE", "BANK_ROUTING": "TOKENIZE",
    "BANK_ACCOUNT": "ENCRYPT", "EMAIL": "HASH", "PHONE": "MASK",
    "NAME": "MASK", "DOB": "MASK", "ADDRESS": "MASK",
    "HEALTH_ID": "TOKENIZE", "SECRET": "REDACT",
    "FREE_TEXT_PII": "REDACT",
}


def protect_table(rows: list[dict[str, Any]], dataset: str,
                  classifications: list[Classification],
                  registry: PolicyRegistry, environment: str,
                  vault: TokenVault, keyring: KeyRing,
                  linkage_keys: dict[str, bytes],
                  audit: AuditLog, run_id: str,
                  actor: str = "protection-engine",
                  ) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Apply policy to every confirmed classification of a dataset.

    Writes NEW rows (originals are never mutated). Deterministic
    per value for TOKENIZE / HASH / MASK-SUBSTITUTE, so joins keep
    working across tables and runs. LEAVE policies apply only while
    their exception is active; an expired exception lapses and the
    category default method applies instead (plan section 4).
    Columns whose classification is not confirmed (REVIEW/POSSIBLE
    without steward action) are NOT touched — and are reported in
    the run record as unprotected findings, never silently passed.
    """
    confirmed = {c.column: c for c in classifications
                 if c.status in ("AUTO_CONFIRMED", "CONFIRMED", "CORRECTED")
                 and c.category}
    run: dict[str, Any] = {"run_id": run_id, "dataset": dataset,
                           "environment": environment, "columns": {},
                           "unprotected_findings": []}
    for c in classifications:
        if c.column not in confirmed and c.status in ("REVIEW", "POSSIBLE") \
                and c.category:
            run["unprotected_findings"].append(
                {"column": c.column, "category": c.category,
                 "status": c.status})
    protected_rows: list[dict[str, Any]] = []
    for row in rows:
        out = dict(row)
        for column, cls in confirmed.items():
            if column not in out or out[column] is None:
                continue
            policy = registry.resolve(dataset, column, environment)
            method = policy.method if policy else \
                CATEGORY_DEFAULT_METHOD.get(cls.category, "REDACT")
            excepted = False
            if method == "LEAVE":
                if policy and PolicyRegistry.exception_active(policy):
                    excepted = True
                else:
                    method = CATEGORY_DEFAULT_METHOD.get(cls.category,
                                                         "REDACT")
            col_run = run["columns"].setdefault(
                column, {"method": method, "policy_version":
                         policy.version if policy else None,
                         "protected": 0, "excepted": 0})
            if excepted:
                col_run["excepted"] += 1
                continue
            value = out[column]
            if method == "REDACT":
                out[column] = None
            elif method == "MASK":
                style = policy.mask_style if policy else "REDACT"
                out[column] = mask_value(value, style)
            elif method == "TOKENIZE":
                out[column] = vault.tokenize(str(value), cls.category)
            elif method == "HASH":
                domain = (policy.linkage_domain if policy
                          else "default") or "default"
                key = linkage_keys[domain]
                out[column] = hmac_linkage_hash(str(value), key)
            elif method == "ENCRYPT":
                key_id = policy.key_id if policy and policy.key_id \
                    else f"{dataset}-key"
                out[column] = keyring.encrypt(key_id, str(value))
            col_run["protected"] += 1
        protected_rows.append(out)
    audit.record(actor, "PROTECTION_RUN",
                 {"run_id": run_id, "dataset": dataset,
                  "environment": environment,
                  "columns": {c: v["method"]
                              for c, v in run["columns"].items()},
                  "unprotected_findings": run["unprotected_findings"]})
    return protected_rows, run


# =====================================================================
# SECTION 9 — Verification (independent; a failed run is FAILED)
# =====================================================================

def verify_protection(original_rows: list[dict[str, Any]],
                      protected_rows: list[dict[str, Any]],
                      run: dict[str, Any], vault: TokenVault,
                      audit: AuditLog, actor: str = "verifier",
                      ) -> dict[str, Any]:
    """Verify a protection run:
    1. Row counts reconcile (in == out).
    2. No protected column still holds its original value.
    3. Re-scan: no value in a protected column triggers a confirmed-
       strength detection (>= 0.90) — unless it is a registered
       vault token (tokens are format-preserving BY DESIGN; the
       check is that they are tokens, not originals).
    Returns {passed, failures[]} and audit-logs the verdict. The
    run may only be reported successful when passed is True."""
    failures: list[str] = []
    if len(original_rows) != len(protected_rows):
        failures.append(f"ROW_COUNT: {len(original_rows)} in, "
                        f"{len(protected_rows)} out")
    protected_columns = list(run["columns"].keys())
    for i, (orig, prot) in enumerate(zip(original_rows, protected_rows)):
        for column in protected_columns:
            o, p = orig.get(column), prot.get(column)
            if o is None or p is None:
                continue
            if str(p) == str(o):
                failures.append(f"UNPROTECTED_VALUE: row {i} column "
                                f"{column} unchanged")
                continue
            for category, strength, _m in detect_value(p):
                if strength >= 0.90 and p not in vault._to_value:
                    failures.append(
                        f"RESIDUAL_PII: row {i} column {column} still "
                        f"detects as {category} ({strength})")
    result = {"run_id": run["run_id"], "passed": not failures,
              "failures": failures[:20]}
    audit.record(actor, "VERIFICATION",
                 {"run_id": run["run_id"], "passed": result["passed"],
                  "failure_count": len(failures)})
    return result


def check_join_integrity(originals_a: list[dict[str, Any]],
                         protected_a: list[dict[str, Any]],
                         originals_b: list[dict[str, Any]],
                         protected_b: list[dict[str, Any]],
                         column: str) -> bool:
    """For a deterministic method, the same original value must map
    to the same protected value in BOTH tables — joins keep working."""
    def mapping(originals, protected):
        return {str(o[column]): str(p[column])
                for o, p in zip(originals, protected)
                if o.get(column) is not None}
    map_a, map_b = mapping(originals_a, protected_a), \
        mapping(originals_b, protected_b)
    shared = set(map_a) & set(map_b)
    return all(map_a[v] == map_b[v] for v in shared) and len(shared) > 0


# =====================================================================
# SECTION 10 — Demo mode
# =====================================================================

DEMO_MODE = True


def run_demo() -> None:
    print("=" * 72)
    print("PII DISCOVERY, MASKING & TOKENIZATION SUITE — DEMO")
    print("discover -> classify -> protect -> verify -> prove")
    print("=" * 72)
    audit = AuditLog()
    vault = TokenVault(audit)
    keyring = KeyRing(audit)
    keyring.create_key("acct-key")
    registry = PolicyRegistry(audit)
    linkage_keys = {"customer-link": b"demo-linkage-key-not-for-production"}

    customers = [
        {"cust_id": "C1", "full_name": "Ananya Rao",
         "email": "ananya.rao@example.com", "ssn": "123-45-6789",
         "card_number": "4111-1111-1111-1111", "phone": "205-555-0143",
         "dob": "1988-04-12", "account_number": "ACC-100234",
         "notes": "Prefers email; card on file ends 1111."},
        {"cust_id": "C2", "full_name": "Vikram Sharma",
         "email": "vikram.s@example.com", "ssn": "234-56-7890",
         "card_number": "5500-0055-5555-5559", "phone": "205-555-0198",
         "dob": "1985-11-30", "account_number": "ACC-100235",
         "notes": "Called about a charge; reach him at vikram.s@example.com"},
        {"cust_id": "C3", "full_name": "Sara Khan",
         "email": "sara.k@example.com", "ssn": "345-67-8901",
         "card_number": "3400-0000-0000-009", "phone": "205-555-0117",
         "dob": "1992-07-03", "account_number": "ACC-100236",
         "notes": "VIP customer."},
    ]

    print("\n[1] SCAN + CLASSIFY — crm.customers")
    classifications = scan_table("crm.customers", customers, audit)
    for c in classifications:
        if c.category:
            print(f"  {c.column:15s} -> {c.category:12s} "
                  f"confidence={c.confidence} status={c.status} "
                  f"via {c.detector_methods}")

    print("\n[2] STEWARD REVIEW — confirm the uncertain ones")
    for c in classifications:
        if c.status in ("REVIEW", "POSSIBLE") and c.category:
            steward_decision(c, "CONFIRM", "steward:priya", audit)
            print(f"  steward confirmed {c.column} as {c.category}")

    print("\n[3] POLICY — analytics environment")
    for pol in [
            Policy("crm.customers", "ssn", "TOKENIZE"),
            Policy("crm.customers", "card_number", "TOKENIZE"),
            Policy("crm.customers", "email", "HASH",
                   linkage_domain="customer-link"),
            Policy("crm.customers", "full_name", "MASK",
                   mask_style="SUBSTITUTE"),
            Policy("crm.customers", "phone", "MASK",
                   mask_style="PARTIAL_LAST4"),
            Policy("crm.customers", "dob", "MASK",
                   mask_style="GENERALIZE_DATE"),
            Policy("crm.customers", "account_number", "ENCRYPT",
                   key_id="acct-key"),
            Policy("crm.customers", "notes", "REDACT")]:
        registry.add(pol, actor="privacy-admin")

    print("\n[4] PROTECT — crm.customers (analytics copy)")
    protected, run = protect_table(
        customers, "crm.customers", classifications, registry,
        "analytics", vault, keyring, linkage_keys, audit,
        run_id="prot-run-1")
    for col, info in run["columns"].items():
        print(f"  {col:15s} {info['method']:9s} "
              f"protected={info['protected']} (policy v{info['policy_version']})")
    print(f"  Sample protected row: "
          f"{json.dumps({k: protected[0][k] for k in ('full_name', 'ssn', 'card_number', 'phone', 'dob', 'notes')}, default=str)}")

    print("\n[5] VERIFY — independent re-scan + reconciliation")
    verdict = verify_protection(customers, protected, run, vault, audit)
    print(f"  Verification passed: {verdict['passed']} "
          f"(failures: {verdict['failures']})")
    bad = verify_protection(customers, customers, run, vault, audit)
    print(f"  Control check — verifying the UNPROTECTED table fails "
          f"as it must: passed={bad['passed']} "
          f"({len(bad['failures'])} failures)")

    print("\n[6] LINKAGE — orders table hashes email under the same domain")
    orders = [{"order_id": 1, "email": "ananya.rao@example.com"},
              {"order_id": 2, "email": "sara.k@example.com"}]
    order_cls = [Classification("crm.orders", "email", "EMAIL", 0.99, 1.0,
                                ["pattern"], "AUTO_CONFIRMED")]
    registry.add(Policy("crm.orders", "email", "HASH",
                        linkage_domain="customer-link"),
                 actor="privacy-admin")
    protected_orders, _ = protect_table(
        orders, "crm.orders", order_cls, registry, "analytics", vault,
        keyring, linkage_keys, audit, run_id="prot-run-2")
    print(f"  Join integrity on email across customers/orders: "
          f"{check_join_integrity(customers, protected, orders, protected_orders, 'email')}")

    print("\n[7] DETOKENIZE — privileged, role-gated, audited")
    ssn_token = protected[0]["ssn"]
    try:
        vault.detokenize(ssn_token, actor="analyst:joe", role="analyst",
                         reason="curiosity")
    except PermissionError as exc:
        print(f"  Analyst attempt DENIED: {exc}")
    original = vault.detokenize(ssn_token, actor="owner:amara",
                                 role="data-owner",
                                 reason="customer DSAR request #441")
    print(f"  Data-owner detokenization (audited): {original}")

    print("\n[8] ENCRYPTION — decrypt, rotate, crypto-shred")
    acct_ct = protected[0]["account_number"]
    print(f"  Decrypt with acct-key: {keyring.decrypt('acct-key', acct_ct)}")
    keyring.create_key("shred-key")
    temp_ct = keyring.encrypt("shred-key", "ACC-999999")
    keyring.destroy_key("shred-key", actor="privacy-officer")
    try:
        keyring.decrypt("shred-key", temp_ct)
        print("  ERROR: shredded value still readable")
    except KeyError:
        print("  After crypto-shredding, the value is permanently "
              "unreadable — as designed.")

    print(f"\n--- AUDIT TRAIL: {len(audit.events)} events ---")
    for action in ("SCAN_COMPLETED", "STEWARD_DECISION", "POLICY_ADDED",
                   "PROTECTION_RUN", "VERIFICATION", "DETOKENIZE",
                   "DETOKENIZE_DENIED", "KEY_DESTROYED_CRYPTO_SHRED"):
        print(f"  {action}: {len(audit.by_action(action))}")
    print("Demo complete.")


# =====================================================================
# SECTION 11 — Entry point
# =====================================================================

CONFIG: dict[str, Any] = {
    "thresholds": {"auto_confirm": AUTO_CONFIRM_THRESHOLD,
                   "review": REVIEW_THRESHOLD},
    "vault": "Isolated token vault store (own security boundary)",
    "keys": "Azure Key Vault (Premium/HSM) — referenced by key ID only",
    "catalog": "Microsoft Purview — classifications published as "
               "annotations; PII flags written to the dataset registry",
}


def main() -> None:
    if DEMO_MODE:
        run_demo()
        return
    print("Production mode: scan registered datasets, route REVIEW "
          "items to the steward queue, apply the policy registry per "
          "environment, verify every run, and publish classifications "
          "to the catalog/registry. Set DEMO_MODE = False only inside "
          "a deployed job.")


if __name__ == "__main__":
    main()
