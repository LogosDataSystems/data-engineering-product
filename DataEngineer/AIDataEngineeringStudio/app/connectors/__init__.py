"""Connector registry + secrets layer for AI DE Studio backend.

Public surface:

* Contract models and the adapter ABC — :mod:`app.connectors.base`
* Secret references and resolvers — :mod:`app.connectors.secrets`
* Concrete adapters — :mod:`app.connectors.adapters`
* Lookup/registration — :mod:`app.connectors.registry`

Typical use::

    from app.connectors import ConnectionConfig, get_connector
    from app.connectors.secrets import get_default_resolver

    connector = get_connector("postgresql")
    result = connector.test_connection(
        ConnectionConfig(system="postgresql", fields={...}),
        get_default_resolver(),
    )
"""

from app.connectors.adapters import ALL_CONNECTOR_CLASSES
from app.connectors.base import (
    BaseConnector,
    Capabilities,
    ColumnMetadata,
    ConnectionConfig,
    FieldSpec,
    MetadataResult,
    Status,
    TableMetadata,
    TestResult,
    sanitize_message,
)
from app.connectors.registry import (
    CONNECTOR_REGISTRY,
    get_connector,
    list_connectors,
    list_system_ids,
    register,
)
from app.connectors.secrets import (
    AwsSecretsManagerResolver,
    AzureKeyVaultResolver,
    CompositeSecretResolver,
    EnvSecretResolver,
    SecretReference,
    SecretResolver,
    get_default_resolver,
    parse_reference,
)

__all__ = [
    # base contract
    "Status",
    "FieldSpec",
    "Capabilities",
    "ConnectionConfig",
    "TestResult",
    "ColumnMetadata",
    "TableMetadata",
    "MetadataResult",
    "BaseConnector",
    "sanitize_message",
    # registry
    "CONNECTOR_REGISTRY",
    "register",
    "get_connector",
    "list_connectors",
    "list_system_ids",
    "ALL_CONNECTOR_CLASSES",
    # secrets
    "SecretReference",
    "parse_reference",
    "SecretResolver",
    "EnvSecretResolver",
    "AzureKeyVaultResolver",
    "AwsSecretsManagerResolver",
    "CompositeSecretResolver",
    "get_default_resolver",
]
