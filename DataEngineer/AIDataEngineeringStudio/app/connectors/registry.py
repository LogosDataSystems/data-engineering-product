"""Connector registry: the single lookup point for all adapters.

Routers and agents resolve a system id (``"sql_server"``, ``"s3"``, ...)
through :func:`get_connector` and enumerate the catalogue through
:func:`list_connectors`.  All built-in adapters are registered at import
time; :func:`register` exists so tests or future plugins can add more.
"""

from __future__ import annotations

from app.connectors.adapters import ALL_CONNECTOR_CLASSES
from app.connectors.base import BaseConnector

#: system_id -> connector instance, populated below with every adapter.
CONNECTOR_REGISTRY: dict[str, BaseConnector] = {}


def register(connector: BaseConnector | type[BaseConnector]) -> BaseConnector:
    """Register a connector instance (or class, instantiated for you).

    Registering an existing ``system_id`` replaces the previous entry,
    which keeps tests and hot-reload simple.  Returns the instance stored.

    Raises:
        ValueError: If the connector has no ``system_id``.
    """
    instance = connector() if isinstance(connector, type) else connector
    if not instance.system_id:
        raise ValueError(
            f"connector {type(instance).__name__} has no system_id"
        )
    CONNECTOR_REGISTRY[instance.system_id] = instance
    return instance


def get_connector(system_id: str) -> BaseConnector:
    """Return the connector for ``system_id``.

    Raises:
        KeyError: If no connector is registered under that id; the
            message lists the available ids.
    """
    try:
        return CONNECTOR_REGISTRY[system_id]
    except KeyError:
        available = ", ".join(sorted(CONNECTOR_REGISTRY))
        raise KeyError(
            f"unknown connector system {system_id!r}; available: {available}"
        ) from None


def list_connectors() -> list[BaseConnector]:
    """Return all registered connectors, in registration order."""
    return list(CONNECTOR_REGISTRY.values())


def list_system_ids() -> list[str]:
    """Return all registered system ids, in registration order."""
    return list(CONNECTOR_REGISTRY.keys())


# Populate the registry with every built-in adapter.
for _connector_class in ALL_CONNECTOR_CLASSES:
    register(_connector_class)
del _connector_class

__all__ = [
    "CONNECTOR_REGISTRY",
    "register",
    "get_connector",
    "list_connectors",
    "list_system_ids",
]
