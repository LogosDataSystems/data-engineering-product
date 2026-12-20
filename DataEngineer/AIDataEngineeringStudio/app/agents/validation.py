"""Validation for generated code: syntax, credential literals, packages.

The credential scanner is deliberately conservative about *references*:
environment-variable names, ``${VAR}`` placeholders, ``secret://`` URIs and
``<placeholder>`` values are how generated code is supposed to refer to
secrets, so they are not flagged. Actual literal values are.
"""

from __future__ import annotations

import json
import re

from app.agents.models import GeneratedFile, ValidationIssue

# key = "value" / key: 'value' where the key names a credential.
_CREDENTIAL_ASSIGNMENT = re.compile(
    r"""(?ix)
    (?P<key>[A-Za-z0-9_\-]*(?:password|passwd|pwd|secret|api[_-]?key|
        access[_-]?key|private[_-]?key|auth[_-]?token|client[_-]?secret)
        [A-Za-z0-9_\-]*)
    \s*[:=]\s*
    (?P<quote>["'])(?P<value>[^"'\n]{1,200})(?P=quote)
    """
)
# Connection-string style: Password=hunter2;  (unquoted)
_CONNECTION_STRING_SECRET = re.compile(
    r"(?i)\b(?:password|pwd)\s*=\s*(?P<value>[^;\s\"']{3,})"
)
_AWS_ACCESS_KEY = re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b")
_PRIVATE_KEY_BLOCK = re.compile(r"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----")
_BEARER_TOKEN = re.compile(r"(?i)\bBearer\s+[A-Za-z0-9\-._~+/]{20,}={0,2}\b")

_PLACEHOLDER_VALUES = {
    "", "changeme", "change-me", "example", "placeholder", "redacted",
    "your-password", "your_password", "xxx", "xxxx", "todo", "none", "null",
}
_ENV_VAR_NAME = re.compile(r"^[A-Z][A-Z0-9_]{2,}$")


def _is_reference_not_literal(key: str, value: str) -> bool:
    """True when ``value`` is a secret *reference*, not a secret itself."""
    lowered = value.strip().lower()
    if lowered in _PLACEHOLDER_VALUES:
        return True
    if value.startswith(("${", "<", "secret://", "env:", "vault:", "keyvault:")):
        return True
    if "{{" in value or "os.environ" in value or "dbutils" in value:
        return True
    # A *_ref / *_env key holding an ENV_VAR_NAME is a reference by design.
    if key.lower().endswith(("_ref", "_env", "_name", "_reference")) and _ENV_VAR_NAME.match(value):
        return True
    return False


def validate_python_code(code: str, file: str) -> list[ValidationIssue]:
    """Compile ``code`` (without executing it) and report any syntax error."""
    try:
        compile(code, file, "exec")
    except SyntaxError as exc:
        return [ValidationIssue(
            severity="error",
            message=f"Python syntax error at line {exc.lineno}: {exc.msg}",
            file=file,
        )]
    except ValueError as exc:  # e.g. null bytes in source
        return [ValidationIssue(severity="error", message=f"Invalid Python source: {exc}", file=file)]
    return []


def scan_for_credentials(code: str, file: str) -> list[ValidationIssue]:
    """Flag credential literals in ``code``; secret references pass clean."""
    issues: list[ValidationIssue] = []
    seen: set[tuple[int, str]] = set()

    def add(line_no: int, message: str) -> None:
        if (line_no, message) not in seen:
            seen.add((line_no, message))
            issues.append(ValidationIssue(severity="error", message=message, file=file))

    for match in _CREDENTIAL_ASSIGNMENT.finditer(code):
        if _is_reference_not_literal(match.group("key"), match.group("value")):
            continue
        line_no = code.count("\n", 0, match.start()) + 1
        add(line_no, f"Possible hardcoded credential literal for '{match.group('key')}' "
                     f"at line {line_no}; use a secret reference (environment variable / secret scope) instead.")
    for match in _CONNECTION_STRING_SECRET.finditer(code):
        value = match.group("value")
        if _is_reference_not_literal("password", value) or value.startswith(("{", "$", "<")):
            continue
        # Quoted assignments are already reported above; avoid double-counting.
        if code[max(0, match.start() - 1):match.start()] in ("\"", "'"):
            continue
        line_no = code.count("\n", 0, match.start()) + 1
        add(line_no, f"Possible hardcoded password in connection string at line {line_no}; "
                     "use a secret reference instead.")
    for pattern, label in ((_AWS_ACCESS_KEY, "AWS access key id"),
                           (_PRIVATE_KEY_BLOCK, "private key block"),
                           (_BEARER_TOKEN, "bearer token")):
        for match in pattern.finditer(code):
            line_no = code.count("\n", 0, match.start()) + 1
            add(line_no, f"Possible hardcoded {label} at line {line_no}; remove it and use a secret reference.")
    return issues


def validate_package(files: list[GeneratedFile]) -> list[ValidationIssue]:
    """Validate a whole generated package.

    Checks: duplicate/empty files, Python syntax for every ``.py`` file,
    JSON well-formedness for every ``.json`` file, and credential literals
    in every file. Missing core artefacts are warnings, not errors, so
    partial packages (e.g. a single orchestration file) still validate.
    """
    issues: list[ValidationIssue] = []
    names = [f.name for f in files]
    for name in sorted({n for n in names if names.count(n) > 1}):
        issues.append(ValidationIssue(severity="error", message=f"Duplicate file name in package: {name}", file=name))
    for generated in files:
        if not generated.content.strip():
            issues.append(ValidationIssue(severity="error", message="Generated file is empty.", file=generated.name))
            continue
        if generated.name.endswith(".py"):
            issues.extend(validate_python_code(generated.content, generated.name))
        if generated.name.endswith(".json"):
            try:
                json.loads(generated.content)
            except json.JSONDecodeError as exc:
                issues.append(ValidationIssue(
                    severity="error", message=f"Invalid JSON at line {exc.lineno}: {exc.msg}", file=generated.name))
        issues.extend(scan_for_credentials(generated.content, generated.name))
    for expected in ("pipeline.py", "README.md"):
        if expected not in names:
            issues.append(ValidationIssue(severity="warning", message=f"Package has no {expected}.", file=expected))
    return issues
