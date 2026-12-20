"""SQLAlchemy engine/session setup. SQLite by default, PostgreSQL-ready."""
from __future__ import annotations

from sqlalchemy import create_engine
from sqlalchemy.orm import DeclarativeBase, sessionmaker

from app.config import SETTINGS


class Base(DeclarativeBase):
    """Declarative base for all ORM models."""


def make_engine(database_url: str):
    """Create an engine; SQLite needs check_same_thread disabled for FastAPI."""
    connect_args = {"check_same_thread": False} if database_url.startswith("sqlite") else {}
    return create_engine(database_url, connect_args=connect_args, future=True)


ENGINE = make_engine(SETTINGS.database_url)
SessionLocal = sessionmaker(bind=ENGINE, autoflush=False, autocommit=False, future=True)


def get_db():
    """FastAPI dependency yielding a database session."""
    session = SessionLocal()
    try:
        yield session
    finally:
        session.close()


def init_db() -> None:
    """Create tables if missing (local/dev convenience; use Alembic in prod)."""
    from app import models  # noqa: F401  (register models on Base.metadata)

    Base.metadata.create_all(bind=ENGINE)
