"""Connector adapters for every supported source/target system.

Rules every adapter follows:

* Drivers are imported **lazily** inside the method that needs them.  A
  missing driver yields status ``driver_not_installed`` with an install
  hint — never a fake success and never an import-time crash of the app.
* Secret fields hold references only; values arrive here already resolved
  by :meth:`BaseConnector._resolve_config` and are never logged or echoed.
  Driver errors pass through :func:`sanitize_message` with the resolved
  secrets so credentials cannot leak in an error response.
* ``test_connection`` performs a real round-trip (``SELECT 1``, head-bucket,
  topic listing, file read, ...).  ``discover_metadata`` runs real
  information-schema queries / object listings.
"""

from __future__ import annotations

import csv
import json
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime
from pathlib import Path

from app.connectors.base import (
    BaseConnector,
    Capabilities,
    ColumnMetadata,
    ConnectionConfig,
    FieldSpec,
    MetadataResult,
    TableMetadata,
    TestResult,
    sanitize_message,
)
from app.connectors.secrets import SecretResolver, parse_reference

# Short timeouts: a connection test is an interactive wizard step, so it
# must fail fast rather than hang on an unreachable host.
_CONNECT_TIMEOUT_SECONDS = 5
_HTTP_TIMEOUT_SECONDS = 10
_MAX_LISTED_OBJECTS = 1000
_CSV_SAMPLE_ROWS = 5000


def _secret_field(name: str, label: str, required: bool = True,
                  help_text: str | None = None) -> FieldSpec:
    """Build a secret-reference field spec with standard help text."""
    return FieldSpec(
        name=name,
        label=label,
        field_type="password",
        required=required,
        secret_reference=True,
        help_text=help_text
        or "Secret reference only, e.g. env:MY_SECRET, keyvault:my-secret "
           "or aws-sm:my/secret. Never paste the raw secret.",
    )


def _group_columns(
    rows: list[tuple],
) -> list[TableMetadata]:
    """Group information-schema rows into TableMetadata objects.

    Each row is ``(schema_name, table_name, column_name, data_type,
    nullable, is_primary_key)`` already ordered by schema/table/position.
    """
    tables: dict[tuple[str | None, str], TableMetadata] = {}
    for schema_name, table_name, column_name, data_type, nullable, is_pk in rows:
        key = (schema_name, table_name)
        table = tables.get(key)
        if table is None:
            table = TableMetadata(name=table_name, schema_name=schema_name)
            tables[key] = table
        table.columns.append(
            ColumnMetadata(
                name=column_name,
                data_type=str(data_type),
                nullable=bool(nullable),
                is_primary_key=bool(is_pk),
            )
        )
    return list(tables.values())


# ---------------------------------------------------------------------------
# Relational databases
# ---------------------------------------------------------------------------


class SqlServerConnector(BaseConnector):
    """Microsoft SQL Server via pyodbc (ODBC Driver 18)."""

    system_id = "sql_server"
    display_name = "Microsoft SQL Server"
    category = "database"

    def form_schema(self) -> list[FieldSpec]:
        return [
            FieldSpec(name="host", label="Host"),
            FieldSpec(name="port", label="Port", field_type="number",
                      required=False, default="1433"),
            FieldSpec(name="database", label="Database"),
            FieldSpec(name="username", label="Username"),
            _secret_field("password", "Password (secret reference)"),
            FieldSpec(name="encrypt", label="Encrypt connection",
                      field_type="select", required=False, default="true",
                      options=["true", "false"]),
            FieldSpec(name="trust_server_certificate",
                      label="Trust server certificate", field_type="select",
                      required=False, default="false",
                      options=["false", "true"],
                      help_text="Only enable for dev servers with self-signed "
                                "certificates."),
        ]

    def capabilities(self) -> Capabilities:
        # CDC is available via SQL Server Change Data Capture.
        return Capabilities(read=True, write=True, cdc=True, streaming=False)

    def _connect(self, values: dict[str, str]):
        """Open a pyodbc connection; raises ImportError if driver missing."""
        import pyodbc  # Lazy: optional driver.

        def _odbc_escape(value: str) -> str:
            # Brace-quote values so ';' or '}' in a password cannot break
            # (or inject into) the connection string.
            return "{" + value.replace("}", "}}") + "}"

        encrypt = "yes" if values.get("encrypt", "true") == "true" else "no"
        trust = (
            "yes" if values.get("trust_server_certificate") == "true" else "no"
        )
        connection_string = (
            "Driver={ODBC Driver 18 for SQL Server};"
            f"Server=tcp:{values['host']},{values.get('port', '1433')};"
            f"Database={_odbc_escape(values['database'])};"
            f"Uid={_odbc_escape(values['username'])};"
            f"Pwd={_odbc_escape(values['password'])};"
            f"Encrypt={encrypt};TrustServerCertificate={trust};"
            f"Connection Timeout={_CONNECT_TIMEOUT_SECONDS};"
        )
        return pyodbc.connect(connection_string, timeout=_CONNECT_TIMEOUT_SECONDS)

    def test_connection(
        self, config: ConnectionConfig, secret_resolver: SecretResolver
    ) -> TestResult:
        values, failure = self._resolve_config(config, secret_resolver)
        if failure is not None:
            return failure
        started = time.monotonic()
        try:
            connection = self._connect(values)
        except ImportError:
            return self._driver_not_installed(
                "pyodbc",
                "pip install pyodbc (plus Microsoft ODBC Driver 18 for "
                "SQL Server on the host)",
            )
        except Exception as exc:  # pyodbc.Error and friends
            return self._unreachable(
                exc, self._secret_values(self.form_schema(), values)
            )
        try:
            cursor = connection.cursor()
            cursor.execute("SELECT 1")
            cursor.fetchone()
        except Exception as exc:
            return self._unreachable(
                exc, self._secret_values(self.form_schema(), values)
            )
        finally:
            connection.close()
        return self._ok(
            f"Connected to SQL Server database '{values['database']}' "
            f"on {values['host']}.",
            started,
        )

    def discover_metadata(
        self, config: ConnectionConfig, secret_resolver: SecretResolver
    ) -> MetadataResult:
        values, failure = self._resolve_config_for_metadata(
            config, secret_resolver
        )
        if failure is not None:
            return failure
        try:
            connection = self._connect(values)
        except ImportError:
            return self._driver_not_installed_metadata(
                "pyodbc",
                "pip install pyodbc (plus Microsoft ODBC Driver 18 for "
                "SQL Server on the host)",
            )
        except Exception as exc:
            return self._unreachable_metadata(
                exc, self._secret_values(self.form_schema(), values)
            )
        # INFORMATION_SCHEMA for columns; PK membership via TABLE_CONSTRAINTS.
        query = """
            SELECT c.TABLE_SCHEMA, c.TABLE_NAME, c.COLUMN_NAME,
                   c.DATA_TYPE,
                   CASE WHEN c.IS_NULLABLE = 'YES' THEN 1 ELSE 0 END,
                   CASE WHEN pk.COLUMN_NAME IS NOT NULL THEN 1 ELSE 0 END
            FROM INFORMATION_SCHEMA.COLUMNS c
            JOIN INFORMATION_SCHEMA.TABLES t
              ON t.TABLE_SCHEMA = c.TABLE_SCHEMA
             AND t.TABLE_NAME = c.TABLE_NAME
             AND t.TABLE_TYPE = 'BASE TABLE'
            LEFT JOIN (
                SELECT kcu.TABLE_SCHEMA, kcu.TABLE_NAME, kcu.COLUMN_NAME
                FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE kcu
                JOIN INFORMATION_SCHEMA.TABLE_CONSTRAINTS tc
                  ON tc.CONSTRAINT_NAME = kcu.CONSTRAINT_NAME
                 AND tc.TABLE_SCHEMA = kcu.TABLE_SCHEMA
                 AND tc.TABLE_NAME = kcu.TABLE_NAME
                 AND tc.CONSTRAINT_TYPE = 'PRIMARY KEY'
            ) pk
              ON pk.TABLE_SCHEMA = c.TABLE_SCHEMA
             AND pk.TABLE_NAME = c.TABLE_NAME
             AND pk.COLUMN_NAME = c.COLUMN_NAME
            ORDER BY c.TABLE_SCHEMA, c.TABLE_NAME, c.ORDINAL_POSITION
        """
        try:
            cursor = connection.cursor()
            cursor.execute(query)
            rows = [tuple(row) for row in cursor.fetchall()]
        except Exception as exc:
            return self._unreachable_metadata(
                exc, self._secret_values(self.form_schema(), values)
            )
        finally:
            connection.close()
        tables = _group_columns(rows)
        return MetadataResult(
            success=True,
            status="ok",
            message=f"Discovered {len(tables)} table(s) in "
                    f"'{values['database']}'.",
            tables=tables,
        )


class PostgresqlConnector(BaseConnector):
    """PostgreSQL via psycopg2."""

    system_id = "postgresql"
    display_name = "PostgreSQL"
    category = "database"

    def form_schema(self) -> list[FieldSpec]:
        return [
            FieldSpec(name="host", label="Host"),
            FieldSpec(name="port", label="Port", field_type="number",
                      required=False, default="5432"),
            FieldSpec(name="database", label="Database"),
            FieldSpec(name="username", label="Username"),
            _secret_field("password", "Password (secret reference)"),
            FieldSpec(name="sslmode", label="SSL mode", field_type="select",
                      required=False, default="prefer",
                      options=["prefer", "require", "verify-full", "disable"]),
        ]

    def capabilities(self) -> Capabilities:
        # CDC via logical replication / wal2json-style decoding.
        return Capabilities(read=True, write=True, cdc=True, streaming=False)

    def _connect(self, values: dict[str, str]):
        """Open a psycopg2 connection; raises ImportError if driver missing."""
        import psycopg2  # Lazy: optional driver.

        return psycopg2.connect(
            host=values["host"],
            port=int(values.get("port", "5432")),
            dbname=values["database"],
            user=values["username"],
            password=values["password"],
            sslmode=values.get("sslmode", "prefer"),
            connect_timeout=_CONNECT_TIMEOUT_SECONDS,
        )

    def test_connection(
        self, config: ConnectionConfig, secret_resolver: SecretResolver
    ) -> TestResult:
        values, failure = self._resolve_config(config, secret_resolver)
        if failure is not None:
            return failure
        started = time.monotonic()
        try:
            connection = self._connect(values)
        except ImportError:
            return self._driver_not_installed(
                "psycopg2", "pip install psycopg2-binary"
            )
        except Exception as exc:
            return self._unreachable(
                exc, self._secret_values(self.form_schema(), values)
            )
        try:
            with connection.cursor() as cursor:
                cursor.execute("SELECT 1")
                cursor.fetchone()
        except Exception as exc:
            return self._unreachable(
                exc, self._secret_values(self.form_schema(), values)
            )
        finally:
            connection.close()
        return self._ok(
            f"Connected to PostgreSQL database '{values['database']}' "
            f"on {values['host']}.",
            started,
        )

    def discover_metadata(
        self, config: ConnectionConfig, secret_resolver: SecretResolver
    ) -> MetadataResult:
        values, failure = self._resolve_config_for_metadata(
            config, secret_resolver
        )
        if failure is not None:
            return failure
        try:
            connection = self._connect(values)
        except ImportError:
            return self._driver_not_installed_metadata(
                "psycopg2", "pip install psycopg2-binary"
            )
        except Exception as exc:
            return self._unreachable_metadata(
                exc, self._secret_values(self.form_schema(), values)
            )
        query = """
            SELECT c.table_schema, c.table_name, c.column_name,
                   c.data_type,
                   (c.is_nullable = 'YES'),
                   EXISTS (
                       SELECT 1
                       FROM information_schema.table_constraints tc
                       JOIN information_schema.key_column_usage kcu
                         ON kcu.constraint_name = tc.constraint_name
                        AND kcu.table_schema = tc.table_schema
                        AND kcu.table_name = tc.table_name
                       WHERE tc.constraint_type = 'PRIMARY KEY'
                         AND tc.table_schema = c.table_schema
                         AND tc.table_name = c.table_name
                         AND kcu.column_name = c.column_name
                   )
            FROM information_schema.columns c
            JOIN information_schema.tables t
              ON t.table_schema = c.table_schema
             AND t.table_name = c.table_name
             AND t.table_type = 'BASE TABLE'
            WHERE c.table_schema NOT IN ('pg_catalog', 'information_schema')
            ORDER BY c.table_schema, c.table_name, c.ordinal_position
        """
        try:
            with connection.cursor() as cursor:
                cursor.execute(query)
                rows = [tuple(row) for row in cursor.fetchall()]
        except Exception as exc:
            return self._unreachable_metadata(
                exc, self._secret_values(self.form_schema(), values)
            )
        finally:
            connection.close()
        tables = _group_columns(rows)
        return MetadataResult(
            success=True,
            status="ok",
            message=f"Discovered {len(tables)} table(s) in "
                    f"'{values['database']}'.",
            tables=tables,
        )


class OracleConnector(BaseConnector):
    """Oracle Database via python-oracledb (thin mode, no client install)."""

    system_id = "oracle"
    display_name = "Oracle Database"
    category = "database"

    def form_schema(self) -> list[FieldSpec]:
        return [
            FieldSpec(name="host", label="Host"),
            FieldSpec(name="port", label="Port", field_type="number",
                      required=False, default="1521"),
            FieldSpec(name="service_name", label="Service name"),
            FieldSpec(name="username", label="Username"),
            _secret_field("password", "Password (secret reference)"),
            FieldSpec(name="schema_name", label="Schema (owner)",
                      required=False,
                      help_text="Defaults to the connecting user."),
        ]

    def capabilities(self) -> Capabilities:
        # CDC via GoldenGate / LogMiner-based capture.
        return Capabilities(read=True, write=True, cdc=True, streaming=False)

    def _connect(self, values: dict[str, str]):
        """Open an oracledb connection; raises ImportError if missing."""
        import oracledb  # Lazy: optional driver.

        dsn = (
            f"{values['host']}:{values.get('port', '1521')}"
            f"/{values['service_name']}"
        )
        return oracledb.connect(
            user=values["username"],
            password=values["password"],
            dsn=dsn,
            tcp_connect_timeout=_CONNECT_TIMEOUT_SECONDS,
        )

    def test_connection(
        self, config: ConnectionConfig, secret_resolver: SecretResolver
    ) -> TestResult:
        values, failure = self._resolve_config(config, secret_resolver)
        if failure is not None:
            return failure
        started = time.monotonic()
        try:
            connection = self._connect(values)
        except ImportError:
            return self._driver_not_installed(
                "oracledb", "pip install oracledb"
            )
        except Exception as exc:
            return self._unreachable(
                exc, self._secret_values(self.form_schema(), values)
            )
        try:
            with connection.cursor() as cursor:
                cursor.execute("SELECT 1 FROM DUAL")
                cursor.fetchone()
        except Exception as exc:
            return self._unreachable(
                exc, self._secret_values(self.form_schema(), values)
            )
        finally:
            connection.close()
        return self._ok(
            f"Connected to Oracle service '{values['service_name']}' "
            f"on {values['host']}.",
            started,
        )

    def discover_metadata(
        self, config: ConnectionConfig, secret_resolver: SecretResolver
    ) -> MetadataResult:
        values, failure = self._resolve_config_for_metadata(
            config, secret_resolver
        )
        if failure is not None:
            return failure
        try:
            connection = self._connect(values)
        except ImportError:
            return self._driver_not_installed_metadata(
                "oracledb", "pip install oracledb"
            )
        except Exception as exc:
            return self._unreachable_metadata(
                exc, self._secret_values(self.form_schema(), values)
            )
        owner = (values.get("schema_name") or values["username"]).upper()
        query = """
            SELECT c.owner, c.table_name, c.column_name,
                   CASE
                       WHEN c.data_type IN ('VARCHAR2', 'CHAR', 'NVARCHAR2')
                           THEN c.data_type || '(' || c.data_length || ')'
                       WHEN c.data_type = 'NUMBER' AND c.data_precision IS NOT NULL
                           THEN 'NUMBER(' || c.data_precision || ',' ||
                                NVL(c.data_scale, 0) || ')'
                       ELSE c.data_type
                   END,
                   CASE WHEN c.nullable = 'Y' THEN 1 ELSE 0 END,
                   CASE WHEN pk.column_name IS NOT NULL THEN 1 ELSE 0 END
            FROM all_tab_columns c
            JOIN all_tables t
              ON t.owner = c.owner AND t.table_name = c.table_name
            LEFT JOIN (
                SELECT con.owner, con.table_name, col.column_name
                FROM all_constraints con
                JOIN all_cons_columns col
                  ON col.owner = con.owner
                 AND col.constraint_name = con.constraint_name
                WHERE con.constraint_type = 'P'
            ) pk
              ON pk.owner = c.owner
             AND pk.table_name = c.table_name
             AND pk.column_name = c.column_name
            WHERE c.owner = :owner
            ORDER BY c.table_name, c.column_id
        """
        try:
            with connection.cursor() as cursor:
                cursor.execute(query, owner=owner)
                rows = [tuple(row) for row in cursor.fetchall()]
        except Exception as exc:
            return self._unreachable_metadata(
                exc, self._secret_values(self.form_schema(), values)
            )
        finally:
            connection.close()
        tables = _group_columns(rows)
        return MetadataResult(
            success=True,
            status="ok",
            message=f"Discovered {len(tables)} table(s) in schema {owner}.",
            tables=tables,
        )


class SnowflakeConnector(BaseConnector):
    """Snowflake via snowflake-connector-python."""

    system_id = "snowflake"
    display_name = "Snowflake"
    category = "warehouse"

    def form_schema(self) -> list[FieldSpec]:
        return [
            FieldSpec(name="account", label="Account",
                      help_text="e.g. xy12345.us-east-1"),
            FieldSpec(name="username", label="Username"),
            _secret_field("password", "Password (secret reference)"),
            FieldSpec(name="warehouse", label="Warehouse"),
            FieldSpec(name="database", label="Database"),
            FieldSpec(name="schema_name", label="Schema", required=False,
                      default="PUBLIC"),
            FieldSpec(name="role", label="Role", required=False),
        ]

    def capabilities(self) -> Capabilities:
        # CDC via Snowflake Streams on tables.
        return Capabilities(read=True, write=True, cdc=True, streaming=False)

    def _connect(self, values: dict[str, str]):
        """Open a Snowflake connection; raises ImportError if missing."""
        import snowflake.connector  # Lazy: optional driver.

        kwargs: dict[str, object] = {
            "account": values["account"],
            "user": values["username"],
            "password": values["password"],
            "warehouse": values["warehouse"],
            "database": values["database"],
            "schema": values.get("schema_name", "PUBLIC"),
            "login_timeout": _CONNECT_TIMEOUT_SECONDS,
            "network_timeout": _CONNECT_TIMEOUT_SECONDS,
        }
        if values.get("role"):
            kwargs["role"] = values["role"]
        return snowflake.connector.connect(**kwargs)

    def test_connection(
        self, config: ConnectionConfig, secret_resolver: SecretResolver
    ) -> TestResult:
        values, failure = self._resolve_config(config, secret_resolver)
        if failure is not None:
            return failure
        started = time.monotonic()
        try:
            connection = self._connect(values)
        except ImportError:
            return self._driver_not_installed(
                "snowflake.connector",
                "pip install snowflake-connector-python",
            )
        except Exception as exc:
            return self._unreachable(
                exc, self._secret_values(self.form_schema(), values)
            )
        try:
            cursor = connection.cursor()
            cursor.execute("SELECT 1")
            cursor.fetchone()
            cursor.close()
        except Exception as exc:
            return self._unreachable(
                exc, self._secret_values(self.form_schema(), values)
            )
        finally:
            connection.close()
        return self._ok(
            f"Connected to Snowflake account '{values['account']}', "
            f"database '{values['database']}'.",
            started,
        )

    def discover_metadata(
        self, config: ConnectionConfig, secret_resolver: SecretResolver
    ) -> MetadataResult:
        values, failure = self._resolve_config_for_metadata(
            config, secret_resolver
        )
        if failure is not None:
            return failure
        try:
            connection = self._connect(values)
        except ImportError:
            return self._driver_not_installed_metadata(
                "snowflake.connector",
                "pip install snowflake-connector-python",
            )
        except Exception as exc:
            return self._unreachable_metadata(
                exc, self._secret_values(self.form_schema(), values)
            )
        schema_name = values.get("schema_name", "PUBLIC").upper()
        # Snowflake INFORMATION_SCHEMA has no PK view join that is portable
        # across editions; primary keys are reported as unknown (False).
        query = """
            SELECT table_schema, table_name, column_name, data_type,
                   CASE WHEN is_nullable = 'YES' THEN 1 ELSE 0 END,
                   0
            FROM information_schema.columns
            WHERE table_schema = %s
            ORDER BY table_name, ordinal_position
        """
        try:
            cursor = connection.cursor()
            cursor.execute(query, (schema_name,))
            rows = [tuple(row) for row in cursor.fetchall()]
            cursor.close()
        except Exception as exc:
            return self._unreachable_metadata(
                exc, self._secret_values(self.form_schema(), values)
            )
        finally:
            connection.close()
        tables = _group_columns(rows)
        return MetadataResult(
            success=True,
            status="ok",
            message=f"Discovered {len(tables)} table(s) in "
                    f"{values['database']}.{schema_name}.",
            tables=tables,
        )


# ---------------------------------------------------------------------------
# Cloud warehouse / object storage / streaming
# ---------------------------------------------------------------------------


class BigQueryConnector(BaseConnector):
    """Google BigQuery via google-cloud-bigquery.

    Authentication: a service-account JSON supplied through a secret
    reference, or Application Default Credentials when the reference field
    is left blank.
    """

    system_id = "bigquery"
    display_name = "Google BigQuery"
    category = "warehouse"

    def form_schema(self) -> list[FieldSpec]:
        return [
            FieldSpec(name="project_id", label="GCP project ID"),
            FieldSpec(name="dataset", label="Dataset", required=False,
                      help_text="Leave blank to list all datasets."),
            FieldSpec(name="location", label="Location", required=False,
                      help_text="e.g. US or europe-west2."),
            _secret_field(
                "credentials_secret",
                "Service-account JSON (secret reference)",
                required=False,
                help_text="Secret reference holding the service-account "
                          "JSON. Leave blank to use Application Default "
                          "Credentials.",
            ),
        ]

    def capabilities(self) -> Capabilities:
        # Streaming inserts / Storage Write API; no native CDC.
        return Capabilities(read=True, write=True, cdc=False, streaming=True)

    def _client(self, values: dict[str, str]):
        """Build a BigQuery client; raises ImportError/ValueError honestly."""
        from google.cloud import bigquery  # Lazy: optional driver.

        credentials = None
        credentials_json = values.get("credentials_secret")
        if credentials_json:
            try:
                info = json.loads(credentials_json)
            except json.JSONDecodeError as exc:
                # Do not include the secret text in the error.
                raise ValueError(
                    "credentials secret is not valid service-account JSON"
                ) from exc
            from google.oauth2 import service_account

            credentials = service_account.Credentials.from_service_account_info(
                info
            )
        return bigquery.Client(
            project=values["project_id"],
            credentials=credentials,
            location=values.get("location") or None,
        )

    def test_connection(
        self, config: ConnectionConfig, secret_resolver: SecretResolver
    ) -> TestResult:
        values, failure = self._resolve_config(config, secret_resolver)
        if failure is not None:
            return failure
        started = time.monotonic()
        try:
            client = self._client(values)
        except ImportError:
            return self._driver_not_installed(
                "google.cloud.bigquery", "pip install google-cloud-bigquery"
            )
        except ValueError as exc:
            return TestResult(
                success=False, status="invalid_config", message=str(exc)
            )
        except Exception as exc:
            return self._unreachable(
                exc, self._secret_values(self.form_schema(), values)
            )
        try:
            # Real round-trip: list at most one dataset in the project.
            next(iter(client.list_datasets(max_results=1)), None)
        except Exception as exc:
            return self._unreachable(
                exc, self._secret_values(self.form_schema(), values)
            )
        return self._ok(
            f"Connected to BigQuery project '{values['project_id']}'.", started
        )

    def discover_metadata(
        self, config: ConnectionConfig, secret_resolver: SecretResolver
    ) -> MetadataResult:
        values, failure = self._resolve_config_for_metadata(
            config, secret_resolver
        )
        if failure is not None:
            return failure
        try:
            client = self._client(values)
        except ImportError:
            return self._driver_not_installed_metadata(
                "google.cloud.bigquery", "pip install google-cloud-bigquery"
            )
        except ValueError as exc:
            return MetadataResult(
                success=False, status="invalid_config", message=str(exc)
            )
        except Exception as exc:
            return self._unreachable_metadata(
                exc, self._secret_values(self.form_schema(), values)
            )
        try:
            if values.get("dataset"):
                dataset_ids = [values["dataset"]]
            else:
                dataset_ids = [
                    dataset.dataset_id
                    for dataset in client.list_datasets(max_results=50)
                ]
            tables: list[TableMetadata] = []
            for dataset_id in dataset_ids:
                dataset_ref = client.dataset(dataset_id)
                for table_item in client.list_tables(dataset_ref):
                    table = client.get_table(table_item.reference)
                    tables.append(
                        TableMetadata(
                            name=table.table_id,
                            schema_name=dataset_id,
                            columns=[
                                ColumnMetadata(
                                    name=field.name,
                                    data_type=field.field_type,
                                    nullable=field.mode != "REQUIRED",
                                    is_primary_key=False,
                                )
                                for field in table.schema
                            ],
                            row_count=table.num_rows,
                        )
                    )
                    if len(tables) >= _MAX_LISTED_OBJECTS:
                        break
                if len(tables) >= _MAX_LISTED_OBJECTS:
                    break
        except Exception as exc:
            return self._unreachable_metadata(
                exc, self._secret_values(self.form_schema(), values)
            )
        return MetadataResult(
            success=True,
            status="ok",
            message=f"Discovered {len(tables)} table(s) across "
                    f"{len(dataset_ids)} dataset(s) in "
                    f"'{values['project_id']}'.",
            tables=tables,
        )


class S3Connector(BaseConnector):
    """Amazon S3 via boto3.

    Credentials: an access-key pair supplied through secret references, or
    the standard boto3 chain (environment / IAM role) when both are blank.
    """

    system_id = "s3"
    display_name = "Amazon S3"
    category = "object_storage"

    def form_schema(self) -> list[FieldSpec]:
        return [
            FieldSpec(name="bucket", label="Bucket"),
            FieldSpec(name="prefix", label="Prefix", required=False),
            FieldSpec(name="region", label="AWS region", required=False),
            FieldSpec(name="endpoint_url", label="Endpoint URL",
                      required=False,
                      help_text="For S3-compatible stores (MinIO etc.)."),
            _secret_field("access_key_id", "Access key ID (secret reference)",
                          required=False),
            _secret_field("secret_access_key",
                          "Secret access key (secret reference)",
                          required=False),
        ]

    def capabilities(self) -> Capabilities:
        return Capabilities(read=True, write=True, cdc=False, streaming=False)

    def _client(self, values: dict[str, str]):
        """Build an S3 client; raises ImportError/ValueError honestly."""
        import boto3  # Lazy: optional driver.

        has_key = bool(values.get("access_key_id"))
        has_secret = bool(values.get("secret_access_key"))
        if has_key != has_secret:
            raise ValueError(
                "access key ID and secret access key must be supplied "
                "together, or both left blank to use the default "
                "credential chain"
            )
        kwargs: dict[str, object] = {
            "region_name": values.get("region") or None,
            "endpoint_url": values.get("endpoint_url") or None,
        }
        if has_key:
            kwargs["aws_access_key_id"] = values["access_key_id"]
            kwargs["aws_secret_access_key"] = values["secret_access_key"]
        return boto3.client("s3", **kwargs)

    def test_connection(
        self, config: ConnectionConfig, secret_resolver: SecretResolver
    ) -> TestResult:
        values, failure = self._resolve_config(config, secret_resolver)
        if failure is not None:
            return failure
        started = time.monotonic()
        try:
            client = self._client(values)
        except ImportError:
            return self._driver_not_installed("boto3", "pip install boto3")
        except ValueError as exc:
            return TestResult(
                success=False, status="invalid_config", message=str(exc)
            )
        try:
            client.head_bucket(Bucket=values["bucket"])
        except Exception as exc:
            return self._unreachable(
                exc, self._secret_values(self.form_schema(), values)
            )
        return self._ok(
            f"Connected to S3 bucket '{values['bucket']}'.", started
        )

    def discover_metadata(
        self, config: ConnectionConfig, secret_resolver: SecretResolver
    ) -> MetadataResult:
        values, failure = self._resolve_config_for_metadata(
            config, secret_resolver
        )
        if failure is not None:
            return failure
        try:
            client = self._client(values)
        except ImportError:
            return self._driver_not_installed_metadata(
                "boto3", "pip install boto3"
            )
        except ValueError as exc:
            return MetadataResult(
                success=False, status="invalid_config", message=str(exc)
            )
        prefix = values.get("prefix", "")
        try:
            response = client.list_objects_v2(
                Bucket=values["bucket"],
                Prefix=prefix,
                MaxKeys=_MAX_LISTED_OBJECTS,
            )
        except Exception as exc:
            return self._unreachable_metadata(
                exc, self._secret_values(self.form_schema(), values)
            )
        objects = response.get("Contents", [])
        # Objects are reported as table entries with no columns: column
        # discovery would require reading each file, which is a pipeline
        # step, not metadata listing.  This is stated in the message.
        tables = [
            TableMetadata(name=obj["Key"], schema_name=values["bucket"])
            for obj in objects
        ]
        truncated = " (truncated at 1000 objects)" if response.get(
            "IsTruncated"
        ) else ""
        return MetadataResult(
            success=True,
            status="ok",
            message=f"Listed {len(tables)} object(s) under "
                    f"s3://{values['bucket']}/{prefix}{truncated}. "
                    "Columns are not inferred from object contents.",
            tables=tables,
        )


class AdlsGen2Connector(BaseConnector):
    """Azure Data Lake Storage Gen2 via azure-storage-file-datalake.

    Authentication: an account key through a secret reference, or
    DefaultAzureCredential (managed identity / Azure CLI) when blank.
    """

    system_id = "adls_gen2"
    display_name = "Azure Data Lake Storage Gen2"
    category = "object_storage"

    def form_schema(self) -> list[FieldSpec]:
        return [
            FieldSpec(name="account_name", label="Storage account name"),
            FieldSpec(name="filesystem", label="Filesystem (container)"),
            FieldSpec(name="prefix", label="Path prefix", required=False),
            _secret_field(
                "account_key",
                "Account key (secret reference)",
                required=False,
                help_text="Leave blank to use DefaultAzureCredential "
                          "(managed identity / Azure CLI).",
            ),
        ]

    def capabilities(self) -> Capabilities:
        return Capabilities(read=True, write=True, cdc=False, streaming=False)

    def _filesystem_client(self, values: dict[str, str]):
        """Build a DataLake filesystem client; ImportError if SDK missing."""
        from azure.storage.filedatalake import DataLakeServiceClient

        account_url = f"https://{values['account_name']}.dfs.core.windows.net"
        if values.get("account_key"):
            credential: object = values["account_key"]
        else:
            from azure.identity import DefaultAzureCredential

            credential = DefaultAzureCredential()
        service = DataLakeServiceClient(
            account_url=account_url, credential=credential
        )
        return service.get_file_system_client(values["filesystem"])

    def test_connection(
        self, config: ConnectionConfig, secret_resolver: SecretResolver
    ) -> TestResult:
        values, failure = self._resolve_config(config, secret_resolver)
        if failure is not None:
            return failure
        started = time.monotonic()
        try:
            filesystem = self._filesystem_client(values)
        except ImportError:
            return self._driver_not_installed(
                "azure.storage.filedatalake",
                "pip install azure-storage-file-datalake azure-identity",
            )
        try:
            # Real round-trip: confirm the filesystem exists.
            if not filesystem.exists():
                return TestResult(
                    success=False,
                    status="unreachable",
                    message=f"filesystem '{values['filesystem']}' does not "
                            f"exist in account '{values['account_name']}'",
                )
        except Exception as exc:
            return self._unreachable(
                exc, self._secret_values(self.form_schema(), values)
            )
        return self._ok(
            f"Connected to ADLS Gen2 filesystem '{values['filesystem']}' "
            f"in account '{values['account_name']}'.",
            started,
        )

    def discover_metadata(
        self, config: ConnectionConfig, secret_resolver: SecretResolver
    ) -> MetadataResult:
        values, failure = self._resolve_config_for_metadata(
            config, secret_resolver
        )
        if failure is not None:
            return failure
        try:
            filesystem = self._filesystem_client(values)
        except ImportError:
            return self._driver_not_installed_metadata(
                "azure.storage.filedatalake",
                "pip install azure-storage-file-datalake azure-identity",
            )
        prefix = values.get("prefix") or None
        try:
            paths = filesystem.get_paths(path=prefix, recursive=True)
            tables: list[TableMetadata] = []
            for path in paths:
                if path.is_directory:
                    continue
                tables.append(
                    TableMetadata(
                        name=path.name, schema_name=values["filesystem"]
                    )
                )
                if len(tables) >= _MAX_LISTED_OBJECTS:
                    break
        except Exception as exc:
            return self._unreachable_metadata(
                exc, self._secret_values(self.form_schema(), values)
            )
        return MetadataResult(
            success=True,
            status="ok",
            message=f"Listed {len(tables)} file(s) in filesystem "
                    f"'{values['filesystem']}'"
                    + (f" under '{prefix}'" if prefix else "")
                    + ". Columns are not inferred from file contents.",
            tables=tables,
        )


class KafkaConnector(BaseConnector):
    """Apache Kafka via confluent-kafka (preferred) or kafka-python."""

    system_id = "kafka"
    display_name = "Apache Kafka"
    category = "streaming"

    def form_schema(self) -> list[FieldSpec]:
        return [
            FieldSpec(name="bootstrap_servers", label="Bootstrap servers",
                      help_text="Comma-separated host:port list."),
            FieldSpec(name="security_protocol", label="Security protocol",
                      field_type="select", required=False,
                      default="PLAINTEXT",
                      options=["PLAINTEXT", "SSL", "SASL_PLAINTEXT",
                               "SASL_SSL"]),
            FieldSpec(name="sasl_mechanism", label="SASL mechanism",
                      field_type="select", required=False,
                      options=["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"]),
            FieldSpec(name="username", label="SASL username", required=False),
            _secret_field("password", "SASL password (secret reference)",
                          required=False),
        ]

    def capabilities(self) -> Capabilities:
        return Capabilities(read=True, write=True, cdc=False, streaming=True)

    def _validate_sasl(self, values: dict[str, str]) -> str | None:
        """Return an error message if SASL settings are incomplete."""
        protocol = values.get("security_protocol", "PLAINTEXT")
        if protocol.startswith("SASL"):
            if not values.get("username") or not values.get("password"):
                return (
                    f"security protocol {protocol} requires a SASL "
                    "username and password secret reference"
                )
        return None

    def _list_topics(
        self, values: dict[str, str]
    ) -> dict[str, int]:
        """Return {topic: partition_count}; ImportError if no driver."""
        protocol = values.get("security_protocol", "PLAINTEXT")
        try:
            from confluent_kafka.admin import AdminClient
        except ImportError:
            AdminClient = None  # type: ignore[assignment]

        if AdminClient is not None:
            conf: dict[str, str] = {
                "bootstrap.servers": values["bootstrap_servers"],
                "security.protocol": protocol,
                "socket.timeout.ms": str(_CONNECT_TIMEOUT_SECONDS * 1000),
            }
            if protocol.startswith("SASL"):
                conf["sasl.mechanism"] = values.get("sasl_mechanism", "PLAIN")
                conf["sasl.username"] = values["username"]
                conf["sasl.password"] = values["password"]
            metadata = AdminClient(conf).list_topics(
                timeout=_CONNECT_TIMEOUT_SECONDS
            )
            return {
                name: len(topic.partitions)
                for name, topic in metadata.topics.items()
            }

        # Fallback driver: kafka-python.
        from kafka import KafkaAdminClient  # Raises ImportError if absent.

        kwargs: dict[str, object] = {
            "bootstrap_servers": values["bootstrap_servers"].split(","),
            "security_protocol": protocol,
            "request_timeout_ms": _CONNECT_TIMEOUT_SECONDS * 1000,
        }
        if protocol.startswith("SASL"):
            kwargs["sasl_mechanism"] = values.get("sasl_mechanism", "PLAIN")
            kwargs["sasl_plain_username"] = values["username"]
            kwargs["sasl_plain_password"] = values["password"]
        admin = KafkaAdminClient(**kwargs)
        try:
            return {name: -1 for name in admin.list_topics()}
        finally:
            admin.close()

    def test_connection(
        self, config: ConnectionConfig, secret_resolver: SecretResolver
    ) -> TestResult:
        values, failure = self._resolve_config(config, secret_resolver)
        if failure is not None:
            return failure
        sasl_error = self._validate_sasl(values)
        if sasl_error:
            return TestResult(
                success=False, status="invalid_config", message=sasl_error
            )
        started = time.monotonic()
        try:
            topics = self._list_topics(values)
        except ImportError:
            return self._driver_not_installed(
                "confluent_kafka", "pip install confluent-kafka"
            )
        except Exception as exc:
            return self._unreachable(
                exc, self._secret_values(self.form_schema(), values)
            )
        return self._ok(
            f"Connected to Kafka at {values['bootstrap_servers']}; "
            f"{len(topics)} topic(s) visible.",
            started,
        )

    def discover_metadata(
        self, config: ConnectionConfig, secret_resolver: SecretResolver
    ) -> MetadataResult:
        values, failure = self._resolve_config_for_metadata(
            config, secret_resolver
        )
        if failure is not None:
            return failure
        sasl_error = self._validate_sasl(values)
        if sasl_error:
            return MetadataResult(
                success=False, status="invalid_config", message=sasl_error
            )
        try:
            topics = self._list_topics(values)
        except ImportError:
            return self._driver_not_installed_metadata(
                "confluent_kafka", "pip install confluent-kafka"
            )
        except Exception as exc:
            return self._unreachable_metadata(
                exc, self._secret_values(self.form_schema(), values)
            )
        # Topics carry no fixed schema (payloads are Avro/JSON/Protobuf per
        # producer), so columns are honestly empty; partition counts are
        # summarised in the message.
        tables = [
            TableMetadata(name=name) for name in sorted(topics)
        ]
        partition_note = ", ".join(
            f"{name} ({count} partitions)"
            for name, count in sorted(topics.items())
            if count >= 0
        )
        return MetadataResult(
            success=True,
            status="ok",
            message=f"Discovered {len(tables)} topic(s)."
                    + (f" {partition_note}." if partition_note else "")
                    + " Topic payload schemas are not inferred.",
            tables=tables,
        )


# ---------------------------------------------------------------------------
# Databricks (Unity Catalog REST)
# ---------------------------------------------------------------------------


class DatabricksDeltaConnector(BaseConnector):
    """Databricks / Delta Lake via the Unity Catalog REST API.

    Uses only the standard library (``urllib``) — no driver install needed.
    Requires a workspace host and a personal-access-token secret reference;
    without them the adapter honestly reports ``not_configured`` rather
    than pretending to connect.  Catalog/schema listing and table-column
    discovery are real REST calls against
    ``/api/2.1/unity-catalog/...``.
    """

    system_id = "databricks_delta"
    display_name = "Databricks Delta Lake"
    category = "lakehouse"

    def form_schema(self) -> list[FieldSpec]:
        return [
            FieldSpec(name="host", label="Workspace host",
                      help_text="e.g. https://adb-123456789.0.azuredatabricks.net"),
            _secret_field("token", "Access token (secret reference)"),
            FieldSpec(name="catalog", label="Unity Catalog catalog",
                      required=False,
                      help_text="Leave blank to list catalogs."),
            FieldSpec(name="schema_name", label="Schema", required=False,
                      help_text="With a catalog, lists that schema's tables."),
        ]

    def capabilities(self) -> Capabilities:
        # Delta Change Data Feed gives CDC; Structured Streaming gives
        # streaming read/write.
        return Capabilities(read=True, write=True, cdc=True, streaming=True)

    def _resolve_or_not_configured(
        self, config: ConnectionConfig, secret_resolver: SecretResolver
    ) -> tuple[dict[str, str], TestResult | None]:
        """Resolve config, mapping missing host/token to not_configured."""
        host = (config.fields.get("host") or "").strip()
        token_ref = (config.fields.get("token") or "").strip()
        if not host or not token_ref:
            return {}, TestResult(
                success=False,
                status="not_configured",
                message="Databricks requires a workspace host and an access "
                        "token secret reference (e.g. env:DATABRICKS_TOKEN); "
                        "one or both are missing",
            )
        if parse_reference(token_ref) is None:
            return {}, TestResult(
                success=False,
                status="invalid_config",
                message="field 'Access token' must be a secret reference "
                        "like env:DATABRICKS_TOKEN; raw tokens are not "
                        "accepted",
            )
        return self._resolve_config(config, secret_resolver)

    @staticmethod
    def _api_get(
        host: str, token: str, path: str, params: dict[str, str] | None = None
    ) -> dict:
        """GET a Unity Catalog endpoint; raises on HTTP/network failure.

        The token travels only in the Authorization header and is never
        included in raised messages.
        """
        base = host.strip().rstrip("/")
        if not base.startswith(("http://", "https://")):
            base = "https://" + base
        url = base + path
        if params:
            url += "?" + urllib.parse.urlencode(params)
        request = urllib.request.Request(
            url,
            headers={
                "Authorization": f"Bearer {token}",
                "Accept": "application/json",
            },
            method="GET",
        )
        try:
            with urllib.request.urlopen(
                request, timeout=_HTTP_TIMEOUT_SECONDS
            ) as response:
                return json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            # Status only; response bodies can echo request context.
            raise ConnectionError(
                f"Databricks API returned HTTP {exc.code} for {path}"
            ) from exc
        except urllib.error.URLError as exc:
            raise ConnectionError(
                f"could not reach Databricks workspace: {exc.reason}"
            ) from exc

    def test_connection(
        self, config: ConnectionConfig, secret_resolver: SecretResolver
    ) -> TestResult:
        values, failure = self._resolve_or_not_configured(
            config, secret_resolver
        )
        if failure is not None:
            return failure
        started = time.monotonic()
        try:
            payload = self._api_get(
                values["host"], values["token"],
                "/api/2.1/unity-catalog/catalogs",
            )
        except Exception as exc:
            return self._unreachable(
                exc, self._secret_values(self.form_schema(), values)
            )
        catalog_count = len(payload.get("catalogs", []))
        return self._ok(
            f"Connected to Databricks workspace {values['host']}; "
            f"{catalog_count} catalog(s) visible.",
            started,
        )

    def discover_metadata(
        self, config: ConnectionConfig, secret_resolver: SecretResolver
    ) -> MetadataResult:
        values, failure = self._resolve_or_not_configured(
            config, secret_resolver
        )
        if failure is not None:
            return MetadataResult(
                success=False, status=failure.status, message=failure.message
            )
        host, token = values["host"], values["token"]
        secrets = self._secret_values(self.form_schema(), values)
        try:
            if not values.get("catalog"):
                payload = self._api_get(
                    host, token, "/api/2.1/unity-catalog/catalogs"
                )
                catalogs = payload.get("catalogs", [])
                return MetadataResult(
                    success=True,
                    status="ok",
                    message=f"Listed {len(catalogs)} catalog(s). Set a "
                            "catalog and schema to discover tables.",
                    tables=[
                        TableMetadata(name=catalog["name"])
                        for catalog in catalogs
                        if catalog.get("name")
                    ],
                )
            if not values.get("schema_name"):
                payload = self._api_get(
                    host, token, "/api/2.1/unity-catalog/schemas",
                    params={"catalog_name": values["catalog"]},
                )
                schemas = payload.get("schemas", [])
                return MetadataResult(
                    success=True,
                    status="ok",
                    message=f"Listed {len(schemas)} schema(s) in catalog "
                            f"'{values['catalog']}'. Set a schema to "
                            "discover tables.",
                    tables=[
                        TableMetadata(
                            name=schema["name"],
                            schema_name=values["catalog"],
                        )
                        for schema in schemas
                        if schema.get("name")
                    ],
                )
            payload = self._api_get(
                host, token, "/api/2.1/unity-catalog/tables",
                params={
                    "catalog_name": values["catalog"],
                    "schema_name": values["schema_name"],
                },
            )
        except Exception as exc:
            return self._unreachable_metadata(exc, secrets)
        tables: list[TableMetadata] = []
        for table in payload.get("tables", []):
            columns = [
                ColumnMetadata(
                    name=column["name"],
                    data_type=column.get("type_text")
                    or column.get("type_name", "unknown"),
                    nullable=bool(column.get("nullable", True)),
                    is_primary_key=False,
                )
                for column in table.get("columns", [])
                if column.get("name")
            ]
            tables.append(
                TableMetadata(
                    name=table.get("name", ""),
                    schema_name=values["schema_name"],
                    columns=columns,
                )
            )
        return MetadataResult(
            success=True,
            status="ok",
            message=f"Discovered {len(tables)} table(s) in "
                    f"{values['catalog']}.{values['schema_name']}.",
            tables=tables,
        )


# ---------------------------------------------------------------------------
# Local files (fully working without optional drivers)
# ---------------------------------------------------------------------------

_INTEGER_RE = re.compile(r"^[+-]?\d+$")
_DECIMAL_RE = re.compile(
    r"^[+-]?(\d+\.\d*|\.\d+|\d+)([eE][+-]?\d+)?$"
)
_DATE_FORMATS = ("%Y-%m-%d", "%Y/%m/%d")
_TIMESTAMP_FORMATS = (
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%d %H:%M:%S.%f",
    "%Y-%m-%dT%H:%M:%S.%f",
)


def _infer_value_type(value: str) -> str:
    """Classify one non-empty CSV cell for schema inference."""
    lowered = value.lower()
    if lowered in ("true", "false"):
        return "boolean"
    if _INTEGER_RE.match(value):
        return "integer"
    if _DECIMAL_RE.match(value) and any(c in value for c in ".eE"):
        return "decimal"
    for fmt in _DATE_FORMATS:
        try:
            datetime.strptime(value, fmt)
            return "date"
        except ValueError:
            continue
    # ISO-8601 timestamps (including offsets / trailing Z).
    try:
        datetime.fromisoformat(value.replace("Z", "+00:00"))
        if "T" in value or " " in value:
            return "timestamp"
    except ValueError:
        pass
    for fmt in _TIMESTAMP_FORMATS:
        try:
            datetime.strptime(value, fmt)
            return "timestamp"
        except ValueError:
            continue
    return "string"


def _merge_types(current: str | None, observed: str) -> str:
    """Widen an inferred column type to also cover ``observed``."""
    if current is None or current == observed:
        return observed
    pair = {current, observed}
    if pair == {"integer", "decimal"}:
        return "decimal"
    if pair == {"date", "timestamp"}:
        return "timestamp"
    return "string"


class CsvFileConnector(BaseConnector):
    """Local CSV file via the standard-library ``csv`` module.

    Fully functional with no optional dependencies: the connection test
    verifies the file exists and parses, and discovery reads the header,
    infers column types from a sample, tracks nullability, and counts rows.
    """

    system_id = "csv_file"
    display_name = "CSV File"
    category = "file"

    def form_schema(self) -> list[FieldSpec]:
        return [
            FieldSpec(name="file_path", label="File path",
                      help_text="Path on the backend host, e.g. "
                                "/data/exports/customers.csv"),
            FieldSpec(name="delimiter", label="Delimiter", required=False,
                      default=",",
                      help_text="Single character; use \\t for tab."),
            FieldSpec(name="encoding", label="Encoding", required=False,
                      default="utf-8"),
            FieldSpec(name="has_header", label="First row is header",
                      field_type="select", required=False, default="true",
                      options=["true", "false"]),
        ]

    def capabilities(self) -> Capabilities:
        return Capabilities(read=True, write=True, cdc=False, streaming=False)

    @staticmethod
    def _delimiter(values: dict[str, str]) -> str:
        """Normalise the delimiter field (``\\t`` means a real tab)."""
        raw = values.get("delimiter", ",")
        if raw == r"\t":
            return "\t"
        return raw

    def _open_reader(self, values: dict[str, str]):
        """Open the CSV and return (file_handle, csv.reader).

        Raises ValueError for a bad delimiter, OSError/UnicodeDecodeError
        for unreadable files — callers map these to honest statuses.
        """
        delimiter = self._delimiter(values)
        if len(delimiter) != 1:
            raise ValueError(
                f"delimiter must be a single character, got {delimiter!r}"
            )
        handle = open(
            values["file_path"],
            "r",
            newline="",
            encoding=values.get("encoding", "utf-8"),
        )
        return handle, csv.reader(handle, delimiter=delimiter)

    def test_connection(
        self, config: ConnectionConfig, secret_resolver: SecretResolver
    ) -> TestResult:
        values, failure = self._resolve_config(config, secret_resolver)
        if failure is not None:
            return failure
        started = time.monotonic()
        path = Path(values["file_path"])
        if not path.exists():
            return TestResult(
                success=False,
                status="unreachable",
                message=f"file not found: {values['file_path']}",
            )
        if not path.is_file():
            return TestResult(
                success=False,
                status="invalid_config",
                message=f"path is not a file: {values['file_path']}",
            )
        try:
            handle, reader = self._open_reader(values)
        except ValueError as exc:
            return TestResult(
                success=False, status="invalid_config", message=str(exc)
            )
        except (OSError, LookupError) as exc:
            return TestResult(
                success=False,
                status="unreachable",
                message=sanitize_message(str(exc)),
            )
        try:
            with handle:
                first_row = next(reader, None)
        except UnicodeDecodeError as exc:
            return TestResult(
                success=False,
                status="invalid_config",
                message=f"could not decode file as "
                        f"{values.get('encoding', 'utf-8')}: {exc.reason}",
            )
        except csv.Error as exc:
            return TestResult(
                success=False,
                status="invalid_config",
                message=f"CSV parse error: {sanitize_message(str(exc))}",
            )
        if first_row is None:
            return TestResult(
                success=False,
                status="invalid_config",
                message=f"file is empty: {values['file_path']}",
            )
        return self._ok(
            f"CSV file '{values['file_path']}' exists and parses "
            f"({len(first_row)} column(s) in first row).",
            started,
        )

    def discover_metadata(
        self, config: ConnectionConfig, secret_resolver: SecretResolver
    ) -> MetadataResult:
        values, failure = self._resolve_config_for_metadata(
            config, secret_resolver
        )
        if failure is not None:
            return failure
        path = Path(values["file_path"])
        if not path.exists():
            return MetadataResult(
                success=False,
                status="unreachable",
                message=f"file not found: {values['file_path']}",
            )
        if not path.is_file():
            return MetadataResult(
                success=False,
                status="invalid_config",
                message=f"path is not a file: {values['file_path']}",
            )
        try:
            handle, reader = self._open_reader(values)
        except ValueError as exc:
            return MetadataResult(
                success=False, status="invalid_config", message=str(exc)
            )
        except (OSError, LookupError) as exc:
            return MetadataResult(
                success=False,
                status="unreachable",
                message=sanitize_message(str(exc)),
            )

        has_header = values.get("has_header", "true") == "true"
        try:
            with handle:
                rows = iter(reader)
                first_row = next(rows, None)
                if first_row is None:
                    return MetadataResult(
                        success=False,
                        status="invalid_config",
                        message=f"file is empty: {values['file_path']}",
                    )
                if has_header:
                    raw_names = [name.strip() for name in first_row]
                    pending_row: list[str] | None = None
                else:
                    raw_names = [
                        f"column_{index + 1}"
                        for index in range(len(first_row))
                    ]
                    pending_row = first_row
                # Disambiguate blank/duplicate header names.
                names: list[str] = []
                seen: dict[str, int] = {}
                for index, raw_name in enumerate(raw_names):
                    name = raw_name or f"column_{index + 1}"
                    seen[name] = seen.get(name, 0) + 1
                    if seen[name] > 1:
                        name = f"{name}_{seen[name]}"
                    names.append(name)

                inferred: list[str | None] = [None] * len(names)
                nullable = [False] * len(names)
                row_count = 0

                def _consume(row: list[str], sample: bool) -> None:
                    nonlocal row_count
                    row_count += 1
                    for index in range(len(names)):
                        cell = row[index].strip() if index < len(row) else ""
                        if cell == "":
                            nullable[index] = True
                        elif sample:
                            inferred[index] = _merge_types(
                                inferred[index], _infer_value_type(cell)
                            )

                if pending_row is not None:
                    _consume(pending_row, sample=True)
                for row in rows:
                    # Blank lines are not data rows.
                    if not row or all(cell.strip() == "" for cell in row):
                        continue
                    _consume(row, sample=row_count < _CSV_SAMPLE_ROWS)
        except UnicodeDecodeError as exc:
            return MetadataResult(
                success=False,
                status="invalid_config",
                message=f"could not decode file as "
                        f"{values.get('encoding', 'utf-8')}: {exc.reason}",
            )
        except csv.Error as exc:
            return MetadataResult(
                success=False,
                status="invalid_config",
                message=f"CSV parse error: {sanitize_message(str(exc))}",
            )

        columns = [
            ColumnMetadata(
                name=name,
                # A column with no observed values is reported as string.
                data_type=inferred[index] or "string",
                nullable=nullable[index],
                is_primary_key=False,
            )
            for index, name in enumerate(names)
        ]
        sampled = min(row_count, _CSV_SAMPLE_ROWS)
        return MetadataResult(
            success=True,
            status="ok",
            message=f"Inferred {len(columns)} column(s) from {sampled} "
                    f"sampled row(s); {row_count} data row(s) total in "
                    f"'{path.name}'.",
            tables=[
                TableMetadata(
                    name=path.stem,
                    schema_name=None,
                    columns=columns,
                    row_count=row_count,
                )
            ],
        )


class ParquetFileConnector(BaseConnector):
    """Local Parquet file via pyarrow (lazy import, honest if missing)."""

    system_id = "parquet_file"
    display_name = "Parquet File"
    category = "file"

    def form_schema(self) -> list[FieldSpec]:
        return [
            FieldSpec(name="file_path", label="File path",
                      help_text="Path on the backend host, e.g. "
                                "/data/exports/customers.parquet"),
        ]

    def capabilities(self) -> Capabilities:
        return Capabilities(read=True, write=True, cdc=False, streaming=False)

    def _parquet_file(self, values: dict[str, str]):
        """Open a pyarrow ParquetFile; ImportError if pyarrow is absent."""
        import pyarrow.parquet as pq  # Lazy: optional driver.

        return pq.ParquetFile(values["file_path"])

    def _preflight(
        self, values: dict[str, str]
    ) -> TestResult | None:
        """Check the path exists before touching the optional driver."""
        path = Path(values["file_path"])
        if not path.exists():
            return TestResult(
                success=False,
                status="unreachable",
                message=f"file not found: {values['file_path']}",
            )
        if not path.is_file():
            return TestResult(
                success=False,
                status="invalid_config",
                message=f"path is not a file: {values['file_path']}",
            )
        return None

    def test_connection(
        self, config: ConnectionConfig, secret_resolver: SecretResolver
    ) -> TestResult:
        values, failure = self._resolve_config(config, secret_resolver)
        if failure is not None:
            return failure
        preflight = self._preflight(values)
        if preflight is not None:
            return preflight
        started = time.monotonic()
        try:
            parquet = self._parquet_file(values)
        except ImportError:
            return self._driver_not_installed(
                "pyarrow", "pip install pyarrow"
            )
        except Exception as exc:
            return TestResult(
                success=False,
                status="invalid_config",
                message=f"could not read Parquet metadata: "
                        f"{sanitize_message(str(exc))}",
            )
        return self._ok(
            f"Parquet file '{values['file_path']}' is readable "
            f"({parquet.metadata.num_rows} row(s), "
            f"{parquet.metadata.num_columns} column(s)).",
            started,
        )

    def discover_metadata(
        self, config: ConnectionConfig, secret_resolver: SecretResolver
    ) -> MetadataResult:
        values, failure = self._resolve_config_for_metadata(
            config, secret_resolver
        )
        if failure is not None:
            return failure
        preflight = self._preflight(values)
        if preflight is not None:
            return MetadataResult(
                success=False,
                status=preflight.status,
                message=preflight.message,
            )
        try:
            parquet = self._parquet_file(values)
        except ImportError:
            return self._driver_not_installed_metadata(
                "pyarrow", "pip install pyarrow"
            )
        except Exception as exc:
            return MetadataResult(
                success=False,
                status="invalid_config",
                message=f"could not read Parquet metadata: "
                        f"{sanitize_message(str(exc))}",
            )
        schema = parquet.schema_arrow
        columns = [
            ColumnMetadata(
                name=field.name,
                data_type=str(field.type),
                nullable=field.nullable,
                is_primary_key=False,
            )
            for field in schema
        ]
        path = Path(values["file_path"])
        return MetadataResult(
            success=True,
            status="ok",
            message=f"Read {len(columns)} column(s) and "
                    f"{parquet.metadata.num_rows} row(s) from "
                    f"'{path.name}' footer metadata.",
            tables=[
                TableMetadata(
                    name=path.stem,
                    schema_name=None,
                    columns=columns,
                    row_count=parquet.metadata.num_rows,
                )
            ],
        )


#: Every adapter class, in registry/display order.
ALL_CONNECTOR_CLASSES: list[type[BaseConnector]] = [
    SqlServerConnector,
    PostgresqlConnector,
    OracleConnector,
    SnowflakeConnector,
    BigQueryConnector,
    S3Connector,
    AdlsGen2Connector,
    KafkaConnector,
    DatabricksDeltaConnector,
    CsvFileConnector,
    ParquetFileConnector,
]

__all__ = [
    "SqlServerConnector",
    "PostgresqlConnector",
    "OracleConnector",
    "SnowflakeConnector",
    "BigQueryConnector",
    "S3Connector",
    "AdlsGen2Connector",
    "KafkaConnector",
    "DatabricksDeltaConnector",
    "CsvFileConnector",
    "ParquetFileConnector",
    "ALL_CONNECTOR_CLASSES",
]
