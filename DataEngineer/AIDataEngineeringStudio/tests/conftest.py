"""Shared fixtures: isolated SQLite DB + TestClient."""
import os
import sys
import tempfile

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

# Point the app at a throwaway DB before importing it.
_tmp = tempfile.mkdtemp()
os.environ["DATABASE_URL"] = f"sqlite:///{_tmp}/test.db"
os.environ["STUDIO_API_KEYS"] = "admin-key:admin,eng-key:engineer,view-key:viewer"
os.environ["STUDIO_ENV"] = "test"

import pytest
from fastapi.testclient import TestClient


@pytest.fixture(scope="session")
def client():
    from app.db import init_db
    from app.main import app

    init_db()
    with TestClient(app) as test_client:
        yield test_client


ADMIN = {"X-API-Key": "admin-key"}
ENGINEER = {"X-API-Key": "eng-key"}
VIEWER = {"X-API-Key": "view-key"}


def sample_spec(**overrides):
    """A valid PipelineSpec dict for tests."""
    spec = {
        "pipeline_name": "orders_to_snowflake",
        "source_system": "sql_server",
        "destination_system": "snowflake",
        "source_table": "dbo.orders",
        "destination_table": "ANALYTICS.ORDERS",
        "columns": [
            {"name": "order_id", "data_type": "bigint", "nullable": False, "is_primary_key": True},
            {"name": "amount", "data_type": "decimal(18,2)", "nullable": True},
            {"name": "updated_at", "data_type": "datetime2", "nullable": False},
        ],
        "mappings": [
            {"source_column": "order_id", "destination_column": "ORDER_ID",
             "source_type": "bigint", "destination_type": "NUMBER"},
            {"source_column": "amount", "destination_column": "AMOUNT",
             "source_type": "decimal(18,2)", "destination_type": "NUMBER(18,2)"},
        ],
        "load_strategy": "incremental",
        "watermark_column": "updated_at",
        "primary_keys": ["order_id"],
        "orchestrator": "airflow",
        "sql_dialect": "snowflake",
    }
    spec.update(overrides)
    return spec
