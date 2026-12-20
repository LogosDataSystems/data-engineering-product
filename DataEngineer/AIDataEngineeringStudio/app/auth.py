"""API-key authentication + RBAC (admin / engineer / viewer).

Keys come from STUDIO_API_KEYS env var as "key:role" pairs. This is a local/
small-deployment mechanism; production should use a real identity provider.
Roles: viewer = read-only, engineer = read + create/generate, admin = all
(including delete). Enforced via the require_role dependency.
"""
from __future__ import annotations

from fastapi import Depends, Header, HTTPException, Request

from app.config import SETTINGS

ROLE_RANK = {"viewer": 1, "engineer": 2, "admin": 3}


def _parse_api_keys(raw: str) -> dict[str, str]:
    """Parse 'key:role,key2:role2' into {key: role}; unknown roles dropped."""
    result: dict[str, str] = {}
    for pair in raw.split(","):
        pair = pair.strip()
        if not pair or ":" not in pair:
            continue
        key, role = pair.rsplit(":", 1)
        if role in ROLE_RANK and key:
            result[key] = role
    return result


API_KEYS = _parse_api_keys(SETTINGS.api_keys)


def current_role(request: Request, x_api_key: str | None = Header(default=None)) -> str:
    """Resolve the caller's role from the X-API-Key header."""
    if x_api_key and x_api_key in API_KEYS:
        role = API_KEYS[x_api_key]
    elif SETTINGS.allow_anonymous_local:
        role = "admin"  # explicit local-demo opt-in only
    elif not API_KEYS and SETTINGS.environment == "local":
        role = "admin"  # zero-config local dev; set STUDIO_API_KEYS to enforce
    else:
        raise HTTPException(status_code=401, detail="Missing or invalid API key")
    request.state.actor_role = role
    return role


def require_role(minimum: str):
    """Dependency factory: require at least the given role."""
    def dependency(role: str = Depends(current_role)) -> str:
        if ROLE_RANK[role] < ROLE_RANK[minimum]:
            raise HTTPException(status_code=403, detail=f"Requires role >= {minimum}")
        return role

    return dependency
