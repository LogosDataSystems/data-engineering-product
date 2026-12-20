"""Base contract for all connectors: schemas, results, and the ABC.

Every adapter in :mod:`app.connectors.adapters` implements
:class:`BaseConnector`.  The shapes defined here are the contract other
layers (API routers, the wizard UI, code generation) depend on:

* :class:`FieldSpec` describes one form field a user must supply.
* :class:`ConnectionConfig` carries the submitted field values.  Fields
  flagged ``secret_reference=True`` contain references (``env:NAME`` etc.),
  never raw secrets — see :mod:`app.connectors.secrets`.
* :class:`TestResult` / :class:`MetadataResult` report outcomes honestly:
  a missing driver is ``driver_not_installed``, an unreachable host is
  ``unreachable``, and success is only ever reported after a real check.
"""

from __future__ import annotations

import re
import time
from abc import ABC, abstractmethod
from typing import Literal

from pydantic import BaseModel, Field

from app.connectors.secrets import SecretResolver, parse_reference

#: The closed set of outcome statuses a connector may report.
Status = Literal[
    "ok",
    "driver_not_installed",
    "unreachable",
    "invalid_config",
    "not_configured",
]


class FieldSpec(BaseModel):
    """One field of a connector's connection form.

    Attributes:
        name: Machine name; the key used in ``ConnectionConfig.fields``.
        label: Human-readable label for the UI.
        field_type: UI hint — ``text``, ``number``, ``select``, ``password``
            (a secret-reference field), ``textarea`` etc.
        required: Whether a non-empty value must be supplied.
        secret_reference: When true, the value must be a secret reference
            (``env:NAME`` / ``keyvault:name`` / ``aws-sm:name``) and is
            resolved through a :class:`SecretResolver` at connect time.
        default: Pre-filled value, also used when the field is omitted.
        options: Allowed values for ``select`` fields.
        help_text: Short guidance shown under the field.
    """

    name: str
    label: str
    field_type: str = "text"
    required: bool = True
    secret_reference: bool = False
    default: str | None = None
    options: list[str] | None = None
    help_text: str | None = None


class Capabilities(BaseModel):
    """What a system can do, used by the wizard to gate pipeline features."""

    read: bool
    write: bool
    cdc: bool
    streaming: bool


class ConnectionConfig(BaseModel):
    """A submitted connection: which system, plus raw field values.

    Secret-bearing fields hold references, not secrets.  Nothing in this
    model should ever contain a credential value.
    """

    system: str
    fields: dict[str, str] = Field(default_factory=dict)


class TestResult(BaseModel):
    """Outcome of a connection test.  ``status`` is one of :data:`Status`."""

    success: bool
    status: Status
    message: str
    latency_ms: float | None = None


class ColumnMetadata(BaseModel):
    """One discovered column."""

    name: str
    data_type: str
    nullable: bool = True
    is_primary_key: bool = False


class TableMetadata(BaseModel):
    """One discovered table / object / topic / file."""

    name: str
    schema_name: str | None = None
    columns: list[ColumnMetadata] = Field(default_factory=list)
    row_count: int | None = None


class MetadataResult(BaseModel):
    """Outcome of metadata discovery.  ``status`` is one of :data:`Status`."""

    success: bool
    status: Status
    message: str
    tables: list[TableMetadata] = Field(default_factory=list)


# Patterns scrubbed from driver error messages before they reach a client.
# Driver exceptions sometimes echo the connection string (and with it the
# password); these patterns plus explicit secret-value replacement keep
# credentials out of API responses and logs.
_SECRET_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"(?i)\b(password|pwd|passwd|secret|token|api[_-]?key)\s*=\s*[^;\s,}]+"),
    re.compile(r"(?i)\b(password|pwd|passwd|secret|token|api[_-]?key)\s*:\s*\S+"),
    re.compile(r"(?i)://([^:/@\s]+):([^@/\s]+)@"),  # user:pass@ in URLs
)


def sanitize_message(message: str, secret_values: list[str] | None = None) -> str:
    """Strip credentials from a driver error message and cap its length.

    Args:
        message: Raw error text from a driver or OS call.
        secret_values: Resolved secret values known to the caller; every
            occurrence is replaced.  Values shorter than 4 characters are
            ignored to avoid mangling unrelated text.
    """
    cleaned = str(message)
    for value in secret_values or []:
        if value and len(value) >= 4:
            cleaned = cleaned.replace(value, "***")
    cleaned = _SECRET_PATTERNS[0].sub(r"\1=***", cleaned)
    cleaned = _SECRET_PATTERNS[1].sub(r"\1: ***", cleaned)
    cleaned = _SECRET_PATTERNS[2].sub(r"://\1:***@", cleaned)
    cleaned = " ".join(cleaned.split())  # collapse whitespace/newlines
    if len(cleaned) > 500:
        cleaned = cleaned[:497] + "..."
    return cleaned


class BaseConnector(ABC):
    """Abstract base class every connector adapter implements.

    Class attributes identify the connector; subclasses implement the form
    schema, capabilities, a real connection test, and real metadata
    discovery.  Shared helpers handle required-field validation and
    secret-reference resolution so no adapter re-implements (or weakens)
    those rules.
    """

    system_id: str = ""
    display_name: str = ""
    category: str = ""

    # -- contract -----------------------------------------------------------

    @abstractmethod
    def form_schema(self) -> list[FieldSpec]:
        """Return the connection-form fields for this system."""
        raise NotImplementedError

    @abstractmethod
    def capabilities(self) -> Capabilities:
        """Return read/write/CDC/streaming capabilities of this system."""
        raise NotImplementedError

    @abstractmethod
    def test_connection(
        self, config: ConnectionConfig, secret_resolver: SecretResolver
    ) -> TestResult:
        """Attempt a real connection; report the outcome honestly."""
        raise NotImplementedError

    @abstractmethod
    def discover_metadata(
        self, config: ConnectionConfig, secret_resolver: SecretResolver
    ) -> MetadataResult:
        """Discover tables/objects/topics; report the outcome honestly."""
        raise NotImplementedError

    # -- shared helpers -----------------------------------------------------

    def _field_specs_by_name(self) -> dict[str, FieldSpec]:
        """Index this connector's form schema by field name."""
        return {spec.name: spec for spec in self.form_schema()}

    def validate_required_fields(self, config: ConnectionConfig) -> list[str]:
        """Return human-readable errors for missing required fields.

        A field counts as supplied when ``config.fields`` has a non-blank
        value for it, or when the spec declares a default.  Error strings
        name fields by label only — never by submitted value.
        """
        errors: list[str] = []
        if config.system and config.system != self.system_id:
            errors.append(
                f"config system {config.system!r} does not match "
                f"connector {self.system_id!r}"
            )
        for spec in self.form_schema():
            if not spec.required:
                continue
            value = config.fields.get(spec.name)
            if value is None or not value.strip():
                if not spec.default:
                    errors.append(f"missing required field: {spec.label} ({spec.name})")
        return errors

    def _resolve_config(
        self, config: ConnectionConfig, secret_resolver: SecretResolver | None
    ) -> tuple[dict[str, str], TestResult | None]:
        """Validate ``config`` and resolve secret references.

        Returns ``(values, None)`` on success, where ``values`` maps field
        name -> usable value (defaults applied, secrets resolved).  On
        failure returns ``({}, TestResult)`` with status:

        * ``invalid_config`` — missing required field, or a secret field
          whose value does not parse as a reference (raw secrets are
          rejected here, and the value is never echoed back);
        * ``not_configured`` — a well-formed reference that the resolver
          could not resolve (unset env var, missing SDK/config, ...).
        """
        errors = self.validate_required_fields(config)
        if errors:
            return {}, TestResult(
                success=False,
                status="invalid_config",
                message="; ".join(errors),
            )

        values: dict[str, str] = {}
        for spec in self.form_schema():
            raw = config.fields.get(spec.name)
            if raw is None or not raw.strip():
                raw = spec.default
            if raw is None or not raw.strip():
                continue  # optional field left blank
            value = raw.strip()
            if spec.secret_reference:
                reference = parse_reference(value)
                if reference is None:
                    return {}, TestResult(
                        success=False,
                        status="invalid_config",
                        message=(
                            f"field '{spec.label}' must be a secret reference "
                            "like env:NAME, keyvault:secret-name or "
                            "aws-sm:secret-name; raw secrets are not accepted"
                        ),
                    )
                resolved = (
                    secret_resolver.resolve(reference)
                    if secret_resolver is not None
                    else None
                )
                if not resolved:
                    return {}, TestResult(
                        success=False,
                        status="not_configured",
                        message=(
                            f"secret reference for field '{spec.label}' "
                            f"({reference}) could not be resolved; check that "
                            "the secret exists and the resolver backend is "
                            "configured"
                        ),
                    )
                values[spec.name] = resolved
            else:
                values[spec.name] = value
        return values, None

    def _resolve_config_for_metadata(
        self, config: ConnectionConfig, secret_resolver: SecretResolver | None
    ) -> tuple[dict[str, str], MetadataResult | None]:
        """Like :meth:`_resolve_config` but failures are MetadataResults."""
        values, failure = self._resolve_config(config, secret_resolver)
        if failure is None:
            return values, None
        return {}, MetadataResult(
            success=False, status=failure.status, message=failure.message
        )

    @staticmethod
    def _secret_values(
        specs: list[FieldSpec], values: dict[str, str]
    ) -> list[str]:
        """Collect resolved secret values so errors can be scrubbed of them."""
        return [
            values[spec.name]
            for spec in specs
            if spec.secret_reference and values.get(spec.name)
        ]

    # -- result constructors ------------------------------------------------

    @staticmethod
    def _ok(message: str, started_at: float) -> TestResult:
        """Successful test result with measured latency."""
        return TestResult(
            success=True,
            status="ok",
            message=message,
            latency_ms=round((time.monotonic() - started_at) * 1000, 2),
        )

    @staticmethod
    def _driver_not_installed(driver: str, install_hint: str) -> TestResult:
        """Honest failure when an optional driver package is absent."""
        return TestResult(
            success=False,
            status="driver_not_installed",
            message=(
                f"driver '{driver}' is not installed in the backend "
                f"environment; install it with: {install_hint}"
            ),
        )

    @staticmethod
    def _driver_not_installed_metadata(
        driver: str, install_hint: str
    ) -> MetadataResult:
        """Metadata-discovery counterpart of :meth:`_driver_not_installed`."""
        result = BaseConnector._driver_not_installed(driver, install_hint)
        return MetadataResult(
            success=False, status=result.status, message=result.message
        )

    @staticmethod
    def _unreachable(
        exc: Exception, secret_values: list[str] | None = None
    ) -> TestResult:
        """Connection failure with a credential-scrubbed driver message."""
        return TestResult(
            success=False,
            status="unreachable",
            message=sanitize_message(str(exc) or exc.__class__.__name__, secret_values),
        )

    @staticmethod
    def _unreachable_metadata(
        exc: Exception, secret_values: list[str] | None = None
    ) -> MetadataResult:
        """Metadata-discovery counterpart of :meth:`_unreachable`."""
        result = BaseConnector._unreachable(exc, secret_values)
        return MetadataResult(
            success=False, status=result.status, message=result.message
        )


__all__ = [
    "Status",
    "FieldSpec",
    "Capabilities",
    "ConnectionConfig",
    "TestResult",
    "ColumnMetadata",
    "TableMetadata",
    "MetadataResult",
    "sanitize_message",
    "BaseConnector",
]
