"""Connection CRUD + test-connection.

Secret-reference enforcement: any field the connector marks
secret_reference=True must contain a reference (env:NAME / keyvault:name /
aws-sm:id). Raw credential values are rejected with 422 and never stored.
"""
from __future__ import annotations

import json

from fastapi import APIRouter, Depends, HTTPException, Request
from sqlalchemy.orm import Session

from app.auth import require_role
from app.connectors.base import ConnectionConfig
from app.connectors.registry import get_connector
from app.connectors.secrets import get_default_resolver, parse_reference
from app.db import get_db
from app.models import AuditLog, Connection
from app.schemas import ConnectionCreate, ConnectionOut, TestConnectionRequest

router = APIRouter(prefix="/connections", tags=["connections"])


def _validate_secret_references(system: str, fields: dict[str, str]) -> None:
    """Reject raw secrets in secret-reference fields."""
    try:
        connector = get_connector(system)
    except KeyError:
        raise HTTPException(status_code=404, detail=f"Unknown system: {system}")
    for field in connector.form_schema():
        if field.secret_reference and fields.get(field.name):
            if parse_reference(fields[field.name]) is None:
                raise HTTPException(
                    status_code=422,
                    detail=(
                        f"Field '{field.name}' must be a secret reference "
                        "(env:NAME, keyvault:name, or aws-sm:id), not a raw value."
                    ),
                )


def _audit(db: Session, request: Request, action: str, resource: str) -> None:
    db.add(AuditLog(actor_role=getattr(request.state, "actor_role", "unknown"),
                    action=action, resource=resource))
    db.commit()


def _to_out(row: Connection) -> ConnectionOut:
    return ConnectionOut(
        id=row.id, name=row.name, system=row.system, role=row.role,
        fields=json.loads(row.fields_json or "{}"),
        created_at=row.created_at, updated_at=row.updated_at,
    )


@router.post("", response_model=ConnectionOut, dependencies=[Depends(require_role("engineer"))])
def create_connection(payload: ConnectionCreate, request: Request, db: Session = Depends(get_db)):
    """Save a connection (secret references only)."""
    _validate_secret_references(payload.system, payload.fields)
    row = Connection(name=payload.name, system=payload.system, role=payload.role,
                     fields_json=json.dumps(payload.fields))
    db.add(row)
    db.commit()
    db.refresh(row)
    _audit(db, request, "connection.create", row.id)
    return _to_out(row)


@router.get("", response_model=list[ConnectionOut], dependencies=[Depends(require_role("viewer"))])
def list_connections(db: Session = Depends(get_db)):
    """List saved connections."""
    return [_to_out(r) for r in db.query(Connection).order_by(Connection.created_at).all()]


@router.get("/{connection_id}", response_model=ConnectionOut, dependencies=[Depends(require_role("viewer"))])
def get_connection(connection_id: str, db: Session = Depends(get_db)):
    """Fetch one connection."""
    row = db.get(Connection, connection_id)
    if row is None:
        raise HTTPException(status_code=404, detail="Connection not found")
    return _to_out(row)


@router.delete("/{connection_id}", dependencies=[Depends(require_role("admin"))])
def delete_connection(connection_id: str, request: Request, db: Session = Depends(get_db)):
    """Delete a connection (admin only)."""
    row = db.get(Connection, connection_id)
    if row is None:
        raise HTTPException(status_code=404, detail="Connection not found")
    db.delete(row)
    db.commit()
    _audit(db, request, "connection.delete", connection_id)
    return {"deleted": connection_id}


@router.post("/test", dependencies=[Depends(require_role("engineer"))])
def test_connection(payload: TestConnectionRequest):
    """Test connectivity via the adapter. Honest statuses: driver_not_installed,
    unreachable, invalid_config — success only on a real connection."""
    _validate_secret_references(payload.system, payload.fields)
    connector = get_connector(payload.system)
    result = connector.test_connection(
        ConnectionConfig(system=payload.system, fields=payload.fields),
        get_default_resolver(),
    )
    return result.model_dump()
