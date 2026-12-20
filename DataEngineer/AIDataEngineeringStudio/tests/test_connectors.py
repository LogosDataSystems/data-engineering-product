"""Connector registry, form schemas, secret references, file adapter."""
import csv
import os

from app.connectors.base import ConnectionConfig
from app.connectors.registry import get_connector, list_connectors
from app.connectors.secrets import get_default_resolver, parse_reference

EXPECTED_SYSTEMS = {
    "sql_server", "postgresql", "oracle", "snowflake", "bigquery", "s3",
    "adls_gen2", "kafka", "databricks_delta", "csv_file", "parquet_file",
}


def test_registry_has_all_adapters():
    systems = {c.system_id for c in list_connectors()}
    assert EXPECTED_SYSTEMS.issubset(systems)


def test_every_connector_has_form_schema_and_capabilities():
    for connector in list_connectors():
        assert connector.form_schema(), connector.system_id
        caps = connector.capabilities()
        assert caps.read or caps.write, connector.system_id


def test_secret_reference_parsing():
    assert parse_reference("env:MY_SECRET").scheme == "env"
    assert parse_reference("keyvault:my-secret").name == "my-secret"
    assert parse_reference("aws-sm:prod/db").scheme == "aws-sm"
    assert parse_reference("hunter2") is None
    assert parse_reference("") is None


def test_env_secret_resolution(monkeypatch):
    monkeypatch.setenv("STUDIO_TEST_SECRET", "s3cr3t-value")
    resolver = get_default_resolver()
    assert resolver.resolve(parse_reference("env:STUDIO_TEST_SECRET")) == "s3cr3t-value"
    assert resolver.resolve(parse_reference("env:DOES_NOT_EXIST_XYZ")) is None


def test_csv_adapter_real_discovery(tmp_path):
    path = tmp_path / "orders.csv"
    with open(path, "w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["order_id", "amount", "is_paid", "order_date"])
        writer.writerow([1, "10.50", "true", "2026-12-01"])
        writer.writerow([2, "20.00", "false", "2026-12-02"])
        writer.writerow([3, "", "true", "2026-12-03"])
    connector = get_connector("csv_file")
    config = ConnectionConfig(system="csv_file", fields={"file_path": str(path)})
    test = connector.test_connection(config, get_default_resolver())
    assert test.success is True
    result = connector.discover_metadata(config, get_default_resolver())
    assert result.success is True
    table = result.tables[0]
    assert table.row_count == 3
    types = {c.name: c.data_type for c in table.columns}
    assert "int" in types["order_id"].lower()
    amount = [c for c in table.columns if c.name == "amount"][0]
    assert amount.nullable is True


def test_missing_driver_is_honest_not_fake_success():
    connector = get_connector("sql_server")
    config = ConnectionConfig(
        system="sql_server",
        fields={"host": "nonexistent.invalid", "database": "db",
                "username": "u", "password": "env:STUDIO_TEST_SECRET"},
    )
    result = connector.test_connection(config, get_default_resolver())
    assert result.success is False
    assert result.status in {"driver_not_installed", "unreachable", "invalid_config", "not_configured"}
