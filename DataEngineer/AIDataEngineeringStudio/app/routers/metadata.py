"""Metadata discovery endpoint (delegates to connector adapters)."""
from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException

from app.auth import require_role
from app.connectors.base import ConnectionConfig
from app.connectors.registry import get_connector
from app.connectors.secrets import get_default_resolver
from app.routers.connections import _validate_secret_references
from app.schemas import DiscoverRequest

router = APIRouter(prefix="/metadata", tags=["metadata"])


@router.post("/discover", dependencies=[Depends(require_role("engineer"))])
def discover(payload: DiscoverRequest):
    """Discover schemas/tables/columns from a source system."""
    _validate_secret_references(payload.system, payload.fields)
    try:
        connector = get_connector(payload.system)
    except KeyError:
        raise HTTPException(status_code=404, detail=f"Unknown system: {payload.system}")
    result = connector.discover_metadata(
        ConnectionConfig(system=payload.system, fields=payload.fields),
        get_default_resolver(),
    )
    return result.model_dump()
