"""Secret-reference parsing and resolution for the connector layer.

Design rule (load-bearing): connection configuration NEVER carries a raw
secret.  A secret-bearing field holds a *reference* such as
``env:PG_PASSWORD``, ``keyvault:pg-password`` or ``aws-sm:prod/pg`` and the
actual value is fetched at connect time through a :class:`SecretResolver`.

Nothing in this module logs, prints, or embeds a resolved secret value in an
exception message.  Resolvers return ``None`` honestly when their SDK or
configuration is missing instead of fabricating a value.
"""

from __future__ import annotations

import os
import re
from abc import ABC, abstractmethod

from pydantic import BaseModel, field_validator

#: Schemes understood by :func:`parse_reference`.
SUPPORTED_SCHEMES: frozenset[str] = frozenset({"env", "keyvault", "aws-sm"})

# Per-scheme name shapes.  These are deliberately strict so that a raw
# password pasted into a reference field (which usually contains characters
# outside these shapes, or no recognised scheme at all) fails to parse and
# is rejected as ``invalid_config`` by the connector layer.
_NAME_PATTERNS: dict[str, re.Pattern[str]] = {
    # POSIX environment variable names.
    "env": re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$"),
    # Azure Key Vault secret names: alphanumerics and hyphens.
    "keyvault": re.compile(r"^[A-Za-z0-9][A-Za-z0-9-]{0,126}$"),
    # AWS Secrets Manager names/ARN-ish paths: alphanumerics and /_+=.@-
    "aws-sm": re.compile(r"^[A-Za-z0-9][A-Za-z0-9/_+=.@-]{0,511}$"),
}


class SecretReference(BaseModel):
    """A parsed secret reference: ``scheme:name`` (e.g. ``env:PG_PASSWORD``)."""

    scheme: str
    name: str

    @field_validator("scheme")
    @classmethod
    def _scheme_must_be_supported(cls, value: str) -> str:
        """Normalise the scheme to lower case and reject unknown schemes."""
        normalised = value.strip().lower()
        if normalised not in SUPPORTED_SCHEMES:
            raise ValueError(
                f"unsupported secret scheme {value!r}; "
                f"supported schemes: {sorted(SUPPORTED_SCHEMES)}"
            )
        return normalised

    @field_validator("name")
    @classmethod
    def _name_must_be_non_empty(cls, value: str) -> str:
        """Reject blank secret names."""
        stripped = value.strip()
        if not stripped:
            raise ValueError("secret reference name must not be empty")
        return stripped

    def __str__(self) -> str:
        """Render back to canonical ``scheme:name`` form (safe to log)."""
        return f"{self.scheme}:{self.name}"


def parse_reference(value: str) -> SecretReference | None:
    """Parse ``scheme:name`` into a :class:`SecretReference`, or ``None``.

    Returns ``None`` (rather than raising) for anything that is not a
    well-formed reference to a supported scheme, so callers can treat a
    non-reference value in a secret field as a configuration error without
    ever echoing the value back.

    Examples:
        >>> parse_reference("env:PG_PASSWORD")
        SecretReference(scheme='env', name='PG_PASSWORD')
        >>> parse_reference("keyvault:pg-password")
        SecretReference(scheme='keyvault', name='pg-password')
        >>> parse_reference("hunter2") is None
        True
    """
    if not isinstance(value, str):
        return None
    candidate = value.strip()
    scheme, separator, name = candidate.partition(":")
    if not separator:
        return None
    scheme = scheme.strip().lower()
    name = name.strip()
    pattern = _NAME_PATTERNS.get(scheme)
    if pattern is None or not pattern.match(name):
        return None
    return SecretReference(scheme=scheme, name=name)


class SecretResolver(ABC):
    """Protocol/ABC for anything that can resolve a secret reference.

    Implementations return the secret value, or ``None`` when the secret
    cannot be obtained (missing variable, missing SDK, missing backend
    configuration, backend error).  They must never log the value.
    """

    @abstractmethod
    def resolve(self, ref: SecretReference) -> str | None:
        """Return the secret value for ``ref``, or ``None`` if unavailable."""
        raise NotImplementedError


class EnvSecretResolver(SecretResolver):
    """Resolve ``env:NAME`` references from the process environment."""

    def resolve(self, ref: SecretReference) -> str | None:
        """Look up ``ref.name`` in ``os.environ`` (``env`` scheme only)."""
        if ref.scheme != "env":
            return None
        value = os.environ.get(ref.name)
        # An empty variable is treated as unset: an empty password is a
        # configuration mistake, not a credential.
        return value if value else None


class AzureKeyVaultResolver(SecretResolver):
    """Resolve ``keyvault:secret-name`` references from Azure Key Vault.

    The Azure SDK (``azure-identity`` + ``azure-keyvault-secrets``) is
    imported lazily inside :meth:`resolve`; if it is not installed, or no
    vault URL is configured, resolution honestly returns ``None``.

    Args:
        vault_url: Vault URL such as ``https://my-vault.vault.azure.net/``.
            Falls back to the ``AZURE_KEYVAULT_URL`` environment variable.
    """

    def __init__(self, vault_url: str | None = None) -> None:
        self._vault_url = vault_url or os.environ.get("AZURE_KEYVAULT_URL")

    def resolve(self, ref: SecretReference) -> str | None:
        """Fetch the secret from Key Vault using DefaultAzureCredential."""
        if ref.scheme != "keyvault" or not self._vault_url:
            return None
        try:
            # Lazy imports: the SDK is an optional dependency.
            from azure.identity import DefaultAzureCredential
            from azure.keyvault.secrets import SecretClient
        except ImportError:
            return None
        try:
            client = SecretClient(
                vault_url=self._vault_url,
                credential=DefaultAzureCredential(),
            )
            secret = client.get_secret(ref.name)
        except Exception:
            # Backend/auth errors are reported as "unavailable"; the
            # exception text is deliberately not propagated or logged here
            # because SDK errors can embed request details.
            return None
        return secret.value if secret.value else None


class AwsSecretsManagerResolver(SecretResolver):
    """Resolve ``aws-sm:secret-name`` references from AWS Secrets Manager.

    ``boto3`` is imported lazily inside :meth:`resolve`; if it is not
    installed, resolution honestly returns ``None``.  Credentials come from
    the standard boto3 chain (environment, shared config, IAM role) — never
    from arguments hardcoded in this codebase.

    Args:
        region_name: AWS region.  Falls back to ``AWS_REGION`` /
            ``AWS_DEFAULT_REGION``, then to boto3's own resolution.
    """

    def __init__(self, region_name: str | None = None) -> None:
        self._region_name = (
            region_name
            or os.environ.get("AWS_REGION")
            or os.environ.get("AWS_DEFAULT_REGION")
        )

    def resolve(self, ref: SecretReference) -> str | None:
        """Fetch ``SecretString`` (or decoded ``SecretBinary``) for the ref."""
        if ref.scheme != "aws-sm":
            return None
        try:
            import boto3  # Lazy import: optional dependency.
        except ImportError:
            return None
        try:
            client = boto3.client("secretsmanager", region_name=self._region_name)
            response = client.get_secret_value(SecretId=ref.name)
        except Exception:
            return None
        secret_string = response.get("SecretString")
        if secret_string:
            return secret_string
        secret_binary = response.get("SecretBinary")
        if secret_binary:
            try:
                return secret_binary.decode("utf-8")
            except (AttributeError, UnicodeDecodeError):
                return None
        return None


class CompositeSecretResolver(SecretResolver):
    """Dispatch resolution to a per-scheme resolver.

    Args:
        resolvers: Mapping of scheme -> resolver.  Schemes without a
            registered resolver resolve to ``None``.
    """

    def __init__(self, resolvers: dict[str, SecretResolver]) -> None:
        self._resolvers = dict(resolvers)

    def resolve(self, ref: SecretReference) -> str | None:
        """Route ``ref`` to the resolver registered for its scheme."""
        resolver = self._resolvers.get(ref.scheme)
        if resolver is None:
            return None
        return resolver.resolve(ref)

    def resolve_reference_string(self, value: str) -> str | None:
        """Parse ``value`` as a reference and resolve it, else ``None``."""
        ref = parse_reference(value)
        if ref is None:
            return None
        return self.resolve(ref)


def get_default_resolver() -> CompositeSecretResolver:
    """Build the default resolver covering env, Key Vault and AWS SM.

    Construction never touches the network and never requires the optional
    Azure/AWS SDKs; those are only imported if a reference of their scheme
    is actually resolved.
    """
    return CompositeSecretResolver(
        {
            "env": EnvSecretResolver(),
            "keyvault": AzureKeyVaultResolver(),
            "aws-sm": AwsSecretsManagerResolver(),
        }
    )


__all__ = [
    "SUPPORTED_SCHEMES",
    "SecretReference",
    "parse_reference",
    "SecretResolver",
    "EnvSecretResolver",
    "AzureKeyVaultResolver",
    "AwsSecretsManagerResolver",
    "CompositeSecretResolver",
    "get_default_resolver",
]
