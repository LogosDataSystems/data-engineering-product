"""Health + catalog endpoints."""
from __future__ import annotations

from fastapi import APIRouter

from app.agents.agents import AGENT_REGISTRY
from app.connectors.registry import list_connectors

router = APIRouter(tags=["health"])


@router.get("/health")
def health() -> dict:
    """Liveness probe; also reports catalog sizes."""
    return {
        "status": "ok",
        "service": "ai-enterprise-data-engineering-studio-backend",
        "connectors": len(list_connectors()),
        "agents": len(AGENT_REGISTRY),
    }


@router.get("/connectors")
def connectors() -> list[dict]:
    """Connector Registry: every adapter with form schema + capabilities."""
    result = []
    for connector in list_connectors():
        result.append(
            {
                "system_id": connector.system_id,
                "display_name": connector.display_name,
                "category": connector.category,
                "capabilities": connector.capabilities().model_dump(),
                "form_schema": [f.model_dump() for f in connector.form_schema()],
            }
        )
    return result


@router.get("/agents")
def agents() -> list[dict]:
    """The 14 studio agents and how each is implemented today."""
    return [
        {"name": name, "class": cls.__name__, "implementation": getattr(cls, "implementation", "rule_based")}
        for name, cls in AGENT_REGISTRY.items()
    ]
