"""Application configuration. All values come from environment variables.

No credentials are hardcoded anywhere in this project. API keys for local
development are supplied via environment; secret *references* (env:NAME,
keyvault:name, aws-sm:id) are resolved by app.connectors.secrets.
"""
from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    """Runtime settings, populated from the environment in load_settings()."""

    database_url: str
    # Comma-separated "key:role" pairs, e.g. "dev-admin-key:admin,dev-view-key:viewer".
    # Local development only; production should front this with real IdP auth.
    api_keys: str
    environment: str
    # When true, requests without an API key are treated as local admin.
    # Default false; set ALLOW_ANONYMOUS_LOCAL=true only for local demos.
    allow_anonymous_local: bool


def load_settings() -> Settings:
    """Build Settings from environment variables with safe local defaults."""
    return Settings(
        database_url=os.environ.get("DATABASE_URL", "sqlite:///./studio.db"),
        api_keys=os.environ.get("STUDIO_API_KEYS", ""),
        environment=os.environ.get("STUDIO_ENV", "local"),
        allow_anonymous_local=os.environ.get("ALLOW_ANONYMOUS_LOCAL", "false").lower() == "true",
    )


SETTINGS = load_settings()
