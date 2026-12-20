"""The 14-agent layer: typed inputs/outputs, deterministic rules first.

Design rules enforced here:

* Every agent has pydantic input/output models and a ``run()`` method.
* Deterministic rule-based logic is the default and is labelled
  ``method="rule_based"``. An LLM is only ever an optional adviser: agents
  accept ``llm_client=None`` and, when a configured client actually answers,
  label the output ``method="llm"``. Nothing here fakes an AI response —
  :class:`NotConfiguredLLMClient` raises :class:`LLMNotConfiguredError`.
* Connectivity/metadata agents delegate to ``app.connectors`` when that
  package is importable and degrade gracefully (with a warning) when it is
  not, instead of inventing connection results.
"""

from __future__ import annotations

import re
from typing import Any, Protocol, runtime_checkable

from pydantic import BaseModel, Field

from app.agents.generation import (
    base_type,
    convert_type,
    generate_deployment_instructions,
    generate_orchestration_file,
    generate_pipeline_code,
    generate_sql,
    generate_test_code,
)
from app.agents.models import (
    ArchitectureRecommendation,
    ColumnMapping,
    DataQualityRule,
    GeneratedFile,
    PipelineSpec,
    SchemaColumn,
    SchemaMappingResult,
    ValidationIssue,
)
from app.agents.validation import scan_for_credentials, validate_package, validate_python_code

# --------------------------------------------------------------------------
# LLM layer (protocol + honest not-configured client)
# --------------------------------------------------------------------------

class LLMNotConfiguredError(RuntimeError):
    """Raised when an LLM is asked to answer but none is configured."""


@runtime_checkable
class LLMClient(Protocol):
    """Minimal LLM interface agents may optionally use as an adviser."""

    def complete(self, prompt: str, system: str | None = None) -> str:
        """Return a completion for ``prompt`` (may raise LLMNotConfiguredError)."""
        ...


class NotConfiguredLLMClient:
    """Default LLM client: refuses clearly instead of faking a response."""

    def complete(self, prompt: str, system: str | None = None) -> str:
        raise LLMNotConfiguredError(
            "No LLM is configured for this deployment. Agents fall back to "
            "deterministic rule-based logic (method='rule_based'); configure a "
            "real LLMClient to enable LLM-assisted output."
        )


def _llm_advice(llm_client: LLMClient | None, prompt: str) -> str | None:
    """Ask the optional LLM adviser; return None to fall back to rules.

    A not-configured (or failing) client is not an error for the caller:
    rule-based output is the designed fallback, labelled as such.
    """
    if llm_client is None:
        return None
    try:
        advice = llm_client.complete(prompt)
    except Exception:
        return None
    return advice.strip() or None


class BaseAgent:
    """Shared agent plumbing: a name and an optional LLM adviser."""

    name: str = "base"

    def __init__(self, llm_client: LLMClient | None = None) -> None:
        self.llm_client = llm_client


# --------------------------------------------------------------------------
# Connector delegation (graceful when app.connectors is absent)
# --------------------------------------------------------------------------

def _load_connector(system: str, connection: dict[str, Any] | None):
    """Best-effort connector setup; (connector, config, resolver, warning).

    Real contract (app.connectors): ``get_connector(system_id)`` returns a
    connector whose ``test_connection(config, resolver)`` /
    ``discover_metadata(config, resolver)`` take a ``ConnectionConfig``
    (system + fields dict of secret *references*) and the default secret
    resolver. Anything unavailable degrades to a warning, never a fake.
    """
    try:
        from app.connectors.base import ConnectionConfig
        from app.connectors.registry import get_connector
        from app.connectors.secrets import get_default_resolver
    except Exception as exc:  # connectors package not built/deployed yet
        return None, None, None, (f"Connector layer unavailable ({type(exc).__name__}: {exc}); "
                                  "returning rule-based guidance only.")
    try:
        fields = {str(k): str(v) for k, v in (connection or {}).items()}
        config = ConnectionConfig(system=system, fields=fields)
        return get_connector(system), config, get_default_resolver(), None
    except Exception as exc:
        return None, None, None, f"Could not build connector for '{system}': {type(exc).__name__}: {exc}"


def _result_attr(result: Any, *names: str) -> Any:
    """Read a field from a pydantic model or dict connector result."""
    for name in names:
        value = result.get(name) if isinstance(result, dict) else getattr(result, name, None)
        if value is not None:
            return value
    return None


# Known-system capability facts used when no live connector is available.
# These describe the system class, not a probed live instance.
_SYSTEM_CAPABILITIES: dict[str, list[str]] = {
    "sql_server": ["jdbc", "cdc", "incremental_watermark"],
    "oracle": ["jdbc", "cdc", "incremental_watermark"],
    "postgres": ["jdbc", "logical_replication_cdc", "incremental_watermark"],
    "mysql": ["jdbc", "binlog_cdc", "incremental_watermark"],
    "snowflake": ["sql", "streams_cdc", "time_travel"],
    "databricks": ["delta", "structured_streaming", "unity_catalog", "merge"],
    "kafka": ["streaming", "schema_registry", "exactly_once_producer"],
    "s3": ["object_storage", "parquet", "delta"],
    "adls": ["object_storage", "parquet", "delta", "unity_catalog_external"],
    "csv": ["file", "batch"],
    "bigquery": ["sql", "merge", "streaming_inserts"],
    "redshift": ["sql", "merge"],
}


def _capabilities(system: str) -> list[str]:
    return list(_SYSTEM_CAPABILITIES.get(system.strip().lower(), ["batch"]))


# --------------------------------------------------------------------------
# 1-5. Discovery / connectivity / metadata agents
# --------------------------------------------------------------------------

class DiscoveryInput(BaseModel):
    system: str
    table: str | None = None
    connection: dict[str, Any] | None = None  # secret REFERENCES only, never values


class DiscoveryOutput(BaseModel):
    system: str
    method: str = "rule_based"
    connector_available: bool = False
    capabilities: list[str] = Field(default_factory=list)
    tables: list[str] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)


class _DiscoveryAgent(BaseAgent):
    """Shared discovery logic; subclasses differ only in role/name."""

    def run(self, request: DiscoveryInput) -> DiscoveryOutput:
        warnings: list[str] = []
        tables: list[str] = []
        capabilities = _capabilities(request.system)
        connector, config, resolver, warning = _load_connector(request.system, request.connection)
        if warning:
            warnings.append(warning)
        if connector is not None:
            try:
                caps = connector.capabilities()
                capabilities = [name for name in ("read", "write", "cdc", "streaming")
                                if _result_attr(caps, name)]
            except Exception as exc:
                warnings.append(f"Connector capabilities() failed: {type(exc).__name__}: {exc}")
            if request.connection:
                try:
                    result = connector.discover_metadata(config, resolver)
                    if _result_attr(result, "success"):
                        tables = [str(_result_attr(t, "name")) for t in (_result_attr(result, "tables") or [])]
                    else:
                        warnings.append(f"Metadata discovery: {_result_attr(result, 'message')}")
                except Exception as exc:
                    warnings.append(f"Connector discover_metadata() failed: {type(exc).__name__}: {exc}")
            else:
                warnings.append("No connection supplied; capabilities are connector-declared, "
                                "but no live table discovery was performed.")
        if request.table and request.table not in tables:
            tables.append(request.table)
        if connector is None:
            warnings.append(
                f"No live discovery performed for '{request.system}'; capabilities are "
                "system-class facts, not probed instance metadata.")
        return DiscoveryOutput(system=request.system, connector_available=connector is not None,
                               capabilities=capabilities, tables=tables, warnings=warnings)


class SourceDiscoveryAgent(_DiscoveryAgent):
    """Discover what a source system offers (tables, CDC/streaming support)."""

    name = "source_discovery"


class DestinationDiscoveryAgent(_DiscoveryAgent):
    """Discover what a destination system offers (merge, SCD, streaming)."""

    name = "destination_discovery"


class ConnectivityInput(BaseModel):
    system: str
    connection: dict[str, Any] | None = None  # secret REFERENCES only, never values


class ConnectivityOutput(BaseModel):
    system: str
    method: str = "rule_based"
    connector_available: bool = False
    connected: bool | None = None  # None = not tested (no connector); never faked True
    detail: str = ""
    warnings: list[str] = Field(default_factory=list)


class _ConnectivityAgent(BaseAgent):
    def run(self, request: ConnectivityInput) -> ConnectivityOutput:
        warnings: list[str] = []
        connector, config, resolver, warning = _load_connector(request.system, request.connection)
        if warning:
            warnings.append(warning)
        if connector is None:
            return ConnectivityOutput(
                system=request.system, connected=None,
                detail="Connectivity not tested: no connector available. This is not a "
                       "success result; configure the connector and secret references to test.",
                warnings=warnings)
        try:
            result = connector.test_connection(config, resolver)
        except Exception as exc:
            detail = f"Connector test_connection() failed: {type(exc).__name__}: {exc}"
            return ConnectivityOutput(system=request.system, connector_available=True,
                                      connected=False, detail=detail, warnings=warnings + [detail])
        connected = bool(_result_attr(result, "success", "connected", "ok"))
        detail = str(_result_attr(result, "message") or f"status={_result_attr(result, 'status')}")
        return ConnectivityOutput(system=request.system, connector_available=True,
                                  connected=connected, detail=detail, warnings=warnings)


class SourceConnectivityAgent(_ConnectivityAgent):
    """Test source connectivity via the connector layer (never fakes success)."""

    name = "source_connectivity"


class DestinationConnectivityAgent(_ConnectivityAgent):
    """Test destination connectivity via the connector layer."""

    name = "destination_connectivity"


class MetadataDiscoveryInput(BaseModel):
    system: str
    table: str
    connection: dict[str, Any] | None = None
    known_columns: list[SchemaColumn] = Field(default_factory=list)


class MetadataDiscoveryOutput(BaseModel):
    system: str
    table: str
    method: str = "rule_based"
    connector_available: bool = False
    columns: list[SchemaColumn] = Field(default_factory=list)
    primary_keys: list[str] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)


class MetadataDiscoveryAgent(BaseAgent):
    """Fetch table schema via connector, else echo caller-known columns."""

    name = "metadata_discovery"

    def run(self, request: MetadataDiscoveryInput) -> MetadataDiscoveryOutput:
        warnings: list[str] = []
        columns = list(request.known_columns)
        connector, config, resolver, warning = _load_connector(request.system, request.connection)
        if warning:
            warnings.append(warning)
        if connector is not None and request.connection:
            try:
                result = connector.discover_metadata(config, resolver)
                if _result_attr(result, "success"):
                    for table in _result_attr(result, "tables") or []:
                        if str(_result_attr(table, "name")).lower() == request.table.lower() \
                                or len(_result_attr(result, "tables") or []) == 1:
                            parsed = _parse_columns(_result_attr(table, "columns") or [])
                            if parsed:
                                columns = parsed
                            break
                else:
                    warnings.append(f"Metadata discovery: {_result_attr(result, 'message')}")
            except Exception as exc:
                warnings.append(f"Connector discover_metadata() failed: {type(exc).__name__}: {exc}")
        elif connector is not None:
            warnings.append("No connection supplied; live metadata discovery not performed.")
        if not columns:
            warnings.append(f"No schema obtained for {request.system}.{request.table}; "
                            "supply known_columns or configure the connector. No schema was invented.")
        return MetadataDiscoveryOutput(
            system=request.system, table=request.table,
            connector_available=connector is not None, columns=columns,
            primary_keys=[c.name for c in columns if c.is_primary_key], warnings=warnings)


def _parse_columns(result: Any) -> list[SchemaColumn]:
    """Tolerantly parse connector schema payloads into SchemaColumns."""
    raw = result.get("columns", []) if isinstance(result, dict) else result
    if not isinstance(raw, (list, tuple)):
        return []
    columns: list[SchemaColumn] = []
    for item in raw:
        if isinstance(item, SchemaColumn):
            columns.append(item)
        elif isinstance(item, dict) and item.get("name"):
            columns.append(SchemaColumn(
                name=str(item["name"]),
                data_type=str(item.get("data_type") or item.get("type") or "string"),
                nullable=bool(item.get("nullable", True)),
                is_primary_key=bool(item.get("is_primary_key") or item.get("primary_key", False))))
        elif isinstance(item, str):
            columns.append(SchemaColumn(name=item, data_type="string"))
        elif getattr(item, "name", None):  # connector ColumnMetadata model
            columns.append(SchemaColumn(
                name=str(item.name), data_type=str(getattr(item, "data_type", "string")),
                nullable=bool(getattr(item, "nullable", True)),
                is_primary_key=bool(getattr(item, "is_primary_key", False))))
    return columns


# --------------------------------------------------------------------------
# 6. Schema mapping
# --------------------------------------------------------------------------

# Source base type -> set of destination base types it converts to safely.
_SAFE_CONVERSIONS: dict[str, set[str]] = {
    "int": {"int", "integer", "bigint", "smallint", "decimal", "numeric", "number", "float", "double", "varchar", "string", "text"},
    "integer": {"int", "integer", "bigint", "decimal", "numeric", "number", "float", "double", "varchar", "string"},
    "bigint": {"bigint", "decimal", "numeric", "number", "varchar", "string"},
    "smallint": {"smallint", "int", "integer", "bigint", "decimal", "numeric", "varchar", "string"},
    "float": {"float", "double", "decimal", "numeric", "varchar", "string"},
    "double": {"double", "decimal", "numeric", "varchar", "string"},
    "decimal": {"decimal", "numeric", "number", "double", "varchar", "string"},
    "numeric": {"numeric", "decimal", "number", "double", "varchar", "string"},
    "varchar": {"varchar", "string", "text", "nvarchar", "char"},
    "string": {"string", "varchar", "text", "nvarchar"},
    "text": {"text", "string", "varchar", "nvarchar"},
    "char": {"char", "varchar", "string", "text"},
    "boolean": {"boolean", "bool", "bit", "int", "varchar", "string"},
    "bool": {"bool", "boolean", "bit", "int", "varchar", "string"},
    "date": {"date", "timestamp", "datetime", "varchar", "string"},
    "timestamp": {"timestamp", "datetime", "date", "varchar", "string"},
    "datetime": {"datetime", "timestamp", "date", "varchar", "string"},
    "binary": {"binary", "varbinary", "bytea", "bytes", "blob"},
    "json": {"json", "jsonb", "variant", "string", "varchar", "text"},
}
_LOSSY_CONVERSIONS = {("double", "int"), ("float", "int"), ("decimal", "int"),
                      ("bigint", "int"), ("timestamp", "date"), ("datetime", "date"),
                      ("text", "varchar"), ("double", "float")}


def _canonical_base(data_type: str) -> str:
    """Base type with dialect decorations folded: TIMESTAMP_NTZ -> timestamp."""
    base = base_type(data_type)
    for suffix in ("_ntz", "_ltz", "_tz"):
        base = base.removesuffix(suffix)
    return {"number": "decimal", "nvarchar": "varchar", "int64": "bigint",
            "float64": "double", "bool": "boolean", "bit": "boolean"}.get(base, base)


def _normalised_name(name: str) -> str:
    """Name key tolerant of case/snake/camel differences: CustomerID ~ customer_id."""
    spaced = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", name)
    return re.sub(r"[^a-z0-9]+", "_", spaced.lower()).strip("_")


def _type_length(data_type: str) -> int | None:
    match = re.search(r"\((\d+)", data_type)
    return int(match.group(1)) if match else None


class SchemaMappingInput(BaseModel):
    source_columns: list[SchemaColumn]
    destination_columns: list[SchemaColumn] = Field(default_factory=list)
    source_system: str = ""
    destination_system: str = ""
    sql_dialect: str = "snowflake"


class SchemaMappingOutput(SchemaMappingResult):
    method: str = "rule_based"


class SchemaMappingAgent(BaseAgent):
    """Map source columns to destination columns with conversion warnings."""

    name = "schema_mapping"

    def run(self, request: SchemaMappingInput) -> SchemaMappingOutput:
        warnings: list[str] = []
        dest_by_key = {_normalised_name(c.name): c for c in request.destination_columns}
        matched_dest: set[str] = set()
        mappings: list[ColumnMapping] = []
        for source in request.source_columns:
            dest = dest_by_key.get(_normalised_name(source.name))
            if request.destination_columns and dest is None:
                warnings.append(f"Source column '{source.name}' has no matching destination column; "
                                "it is mapped to a same-named new column — confirm or drop it.")
            dest_name = dest.name if dest else source.name
            dest_type = dest.data_type if dest else convert_type(source.data_type, request.sql_dialect)
            if dest:
                matched_dest.add(dest.name)
                if not dest.nullable and source.nullable:
                    warnings.append(f"Destination '{dest.name}' is NOT NULL but source '{source.name}' is "
                                    "nullable: nulls will fail or need a default/coalesce transformation.")
            if source.is_primary_key and source.nullable:
                warnings.append(f"Primary key column '{source.name}' is marked nullable; verify the source constraint.")
            src_base = _canonical_base(source.data_type)
            dst_base = _canonical_base(dest_type)
            transformation: str | None = None
            if src_base != dst_base:
                transformation = f"CAST({source.name} AS {dest_type})"
                if (src_base, dst_base) in _LOSSY_CONVERSIONS:
                    warnings.append(f"Lossy conversion {source.name}: {source.data_type} -> {dest_type} "
                                    "may truncate/round values.")
                elif dst_base not in _SAFE_CONVERSIONS.get(src_base, set()):
                    warnings.append(f"Potentially incompatible conversion {source.name}: "
                                    f"{source.data_type} -> {dest_type}; an explicit transformation "
                                    "and data profiling are required.")
            src_len, dst_len = _type_length(source.data_type), _type_length(dest_type)
            if src_len and dst_len and dst_len < src_len and src_base in {"varchar", "char", "nvarchar", "text"}:
                warnings.append(f"Column '{source.name}' narrows from length {src_len} to {dst_len}; "
                                "long values will truncate or fail.")
            mappings.append(ColumnMapping(source_column=source.name, destination_column=dest_name,
                                          source_type=source.data_type, destination_type=dest_type,
                                          transformation=transformation))
        for dest in request.destination_columns:
            if dest.name not in matched_dest:
                warnings.append(f"Destination column '{dest.name}' has no source column; "
                                "it will be NULL/default unless a transformation supplies it.")
                if not dest.nullable:
                    warnings.append(f"Destination column '{dest.name}' is NOT NULL with no source: "
                                    "loads will fail without a default.")
        method = "rule_based"
        advice = _llm_advice(self.llm_client,
                             f"Review these schema mappings for {request.source_system} -> "
                             f"{request.destination_system} and flag risks:\n"
                             + "\n".join(m.model_dump_json() for m in mappings))
        if advice:
            method = "llm"
            warnings.append(f"LLM advisory (verify before acting): {advice[:1000]}")
        return SchemaMappingOutput(mappings=mappings, warnings=warnings, method=method)


# --------------------------------------------------------------------------
# 7. Architecture recommendation
# --------------------------------------------------------------------------

class ArchitectureInput(BaseModel):
    source_system: str
    destination_system: str
    load_strategy: str = "full"
    latency_requirement: str | None = None  # e.g. "real-time", "minutes", "hourly", "daily"
    daily_volume_gb: float | None = None
    transformation_complexity: str = "medium"  # low | medium | high
    industry_context: str | None = None


class ArchitectureOutput(ArchitectureRecommendation):
    method: str = "rule_based"


_STREAMING_SOURCES = {"kafka", "kinesis", "event_hub", "eventhub", "azure_event_hubs", "pubsub"}
_WAREHOUSE_DESTS = {"snowflake", "bigquery", "redshift", "sql_server", "postgres", "postgresql", "synapse", "oracle"}
_LAKEHOUSE_DESTS = {"databricks", "databricks_delta", "s3", "adls", "adls_gen2", "delta", "lakehouse", "gcs"}


class ArchitectureRecommendationAgent(BaseAgent):
    """Recommend ETL / ELT / Streaming / Hybrid from systems + constraints."""

    name = "architecture_recommendation"

    def run(self, request: ArchitectureInput) -> ArchitectureOutput:
        source = request.source_system.strip().lower()
        dest = request.destination_system.strip().lower()
        latency = (request.latency_requirement or "").strip().lower()
        reasoning: list[str] = []
        limitations: list[str] = []
        real_time = latency in {"real-time", "realtime", "seconds", "sub-minute", "streaming"}
        if request.load_strategy == "streaming" or source in _STREAMING_SOURCES or real_time:
            architecture, alternative = "Streaming", "Hybrid (streaming ingest + batch reconciliation)"
            reasoning.append(f"Source '{request.source_system}' / load strategy "
                             f"'{request.load_strategy}' / latency '{latency or 'unspecified'}' "
                             "requires continuous ingestion, not scheduled batches.")
            reasoning.append("Structured streaming with checkpointing gives exactly-once micro-batches "
                             "into the destination with merge/upsert on the business key.")
            limitations += ["Late/out-of-order events need watermarking and a dead-letter path.",
                            "Schema evolution in the stream must be governed (schema registry).",
                            "Streaming compute runs continuously; cost does not scale to zero."]
        elif request.load_strategy == "cdc":
            architecture, alternative = "Hybrid", "ELT with periodic full reconciliation"
            reasoning.append("CDC needs change capture + merge semantics, plus a batch reconciliation "
                             "control-total gate to prove completeness — a hybrid of streaming/batch.")
            reasoning.append("Compacted feeds lose intermediate row versions; without the raw event log, "
                             "a recorded risk sign-off is required (enforced in generated code).")
            limitations += ["Deletes/updates depend on source CDC retention; long outages can force a re-snapshot.",
                            "Ordering guarantees vary by source; deduplicate on (key, commit timestamp)."]
        elif dest in _WAREHOUSE_DESTS and request.transformation_complexity != "high":
            architecture, alternative = "ELT", "ETL with Spark transformations before load"
            reasoning.append(f"Destination '{request.destination_system}' is a SQL warehouse: landing raw "
                             "data and transforming in SQL (ELT) uses its compute and keeps logic auditable.")
            reasoning.append("Staging + MERGE gives SCD1/SCD2 handling and SQL-level DQ/reconciliation.")
            limitations += ["Warehouse compute costs grow with transformation complexity and volume.",
                            "Raw landed data must be access-controlled like production data."]
        elif dest in _LAKEHOUSE_DESTS or request.transformation_complexity == "high":
            architecture, alternative = "ETL", "ELT inside the lakehouse SQL engine"
            reasoning.append(f"Destination '{request.destination_system}' / transformation complexity "
                             f"'{request.transformation_complexity}' favours Spark ETL before/within the lakehouse.")
            reasoning.append("PySpark handles complex joins, dedup and DQ quarantine before the Delta merge.")
            limitations += ["Spark cluster cost and tuning are yours to manage.",
                            "File-size/compaction maintenance is required to keep reads fast."]
        else:
            architecture, alternative = "ETL", "ELT"
            reasoning.append("Default batch ETL: extract, transform in Spark, load with merge/upsert.")
            limitations.append("Batch latency is bounded by the schedule; not suitable for real-time needs.")
        if request.daily_volume_gb and request.daily_volume_gb >= 500:
            reasoning.append(f"Daily volume ~{request.daily_volume_gb:g} GB argues for incremental/CDC "
                             "over full reloads and for partitioned, clustered storage.")
        if request.industry_context:
            reasoning.append(f"Industry context '{request.industry_context}': apply its data-governance, "
                             "retention and audit-evidence requirements to staging/quarantine data too.")
        method = "rule_based"
        advice = _llm_advice(self.llm_client,
                             f"Architecture for {request.source_system} -> {request.destination_system}, "
                             f"strategy={request.load_strategy}, latency={latency}: rule-based pick is "
                             f"{architecture}. Flag any concern in one paragraph.")
        if advice:
            method = "llm"
            reasoning.append(f"LLM advisory (verify before acting): {advice[:1000]}")
        return ArchitectureOutput(architecture=architecture, reasoning=reasoning,
                                  alternative=alternative, limitations=limitations, method=method)


# --------------------------------------------------------------------------
# 8-10. Code generation agents (delegate to generation.py templates)
# --------------------------------------------------------------------------

class CodeGenerationInput(BaseModel):
    spec: PipelineSpec


class CodeGenerationOutput(BaseModel):
    method: str = "rule_based"
    files: list[GeneratedFile] = Field(default_factory=list)
    code: str = ""  # convenience: content of the primary generated file
    warnings: list[str] = Field(default_factory=list)


class PySparkCodeGenerationAgent(BaseAgent):
    """Generate pipeline.py (modular PySpark, secret references only)."""

    name = "pyspark_code_generation"

    def run(self, request: CodeGenerationInput) -> CodeGenerationOutput:
        code = generate_pipeline_code(request.spec)
        issues = validate_python_code(code, "pipeline.py") + scan_for_credentials(code, "pipeline.py")
        return CodeGenerationOutput(
            files=[GeneratedFile(name="pipeline.py", content=code)], code=code,
            warnings=[i.message for i in issues])


class SqlGenerationAgent(BaseAgent):
    """Generate transformation.sql in the destination dialect."""

    name = "sql_generation"

    def run(self, request: CodeGenerationInput) -> CodeGenerationOutput:
        code = generate_sql(request.spec)
        return CodeGenerationOutput(
            files=[GeneratedFile(name="transformation.sql", content=code)], code=code)


class PipelineOrchestrationAgent(BaseAgent):
    """Generate the orchestration artefact for the spec's orchestrator."""

    name = "pipeline_orchestration"

    def run(self, request: CodeGenerationInput) -> CodeGenerationOutput:
        generated = generate_orchestration_file(request.spec)
        issues = validate_package([generated])
        return CodeGenerationOutput(files=[generated], code=generated.content,
                                    warnings=[i.message for i in issues
                                              if i.severity == "error"])


# --------------------------------------------------------------------------
# 11. Data quality
# --------------------------------------------------------------------------

class DataQualityInput(BaseModel):
    columns: list[SchemaColumn] = Field(default_factory=list)
    primary_keys: list[str] = Field(default_factory=list)
    watermark_column: str | None = None
    load_strategy: str = "full"


class DataQualityOutput(BaseModel):
    method: str = "rule_based"
    dq_rules: list[DataQualityRule] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)


class DataQualityAgent(BaseAgent):
    """Derive DQ rules from schema shape: keys, nullability, freshness."""

    name = "data_quality"

    def run(self, request: DataQualityInput) -> DataQualityOutput:
        rules: list[DataQualityRule] = [DataQualityRule(rule_type="row_count", threshold=1)]
        warnings: list[str] = []
        seen: set[tuple[str, str | None]] = {("row_count", None)}

        def add(rule: DataQualityRule) -> None:
            key = (rule.rule_type, rule.column)
            if key not in seen:
                seen.add(key)
                rules.append(rule)

        for key in request.primary_keys:
            add(DataQualityRule(rule_type="not_null", column=key, failure_action="fail"))
            add(DataQualityRule(rule_type="unique", column=key, failure_action="quarantine"))
        for column in request.columns:
            if not column.nullable or column.is_primary_key:
                add(DataQualityRule(rule_type="not_null", column=column.name,
                                    failure_action="fail" if column.is_primary_key else "quarantine"))
            if column.is_primary_key:
                add(DataQualityRule(rule_type="unique", column=column.name))
            if base_type(column.data_type) in {"date", "timestamp", "datetime"}:
                add(DataQualityRule(rule_type="freshness", column=column.name, threshold=48,
                                    failure_action="warn"))
        if request.watermark_column:
            add(DataQualityRule(rule_type="freshness", column=request.watermark_column,
                                threshold=48, failure_action="warn"))
        if request.load_strategy in {"cdc", "streaming"} and not request.primary_keys:
            warnings.append("No primary keys supplied: uniqueness/merge DQ cannot be enforced; "
                            "duplicate events may land.")
        if not request.columns and not request.primary_keys:
            warnings.append("No columns or keys supplied; only a row-count rule could be derived.")
        return DataQualityOutput(dq_rules=rules, warnings=warnings)


# --------------------------------------------------------------------------
# 12. Code review / optimization
# --------------------------------------------------------------------------

class CodeReviewInput(BaseModel):
    files: list[GeneratedFile] = Field(default_factory=list)
    code: str | None = None
    file_name: str = "pipeline.py"


class CodeReviewOutput(BaseModel):
    method: str = "rule_based"
    issues: list[ValidationIssue] = Field(default_factory=list)
    suggestions: list[str] = Field(default_factory=list)


_REVIEW_PATTERNS: list[tuple[str, str]] = [
    (r"\.collect\(\)", "collect() pulls all data to the driver; use aggregations or take(n) instead."),
    (r"SELECT\s+\*", "SELECT * couples the pipeline to source column order; project explicit columns."),
    (r"\.cache\(\)|\.persist\(", "Cached DataFrames must be unpersisted and only cached when reused."),
    (r"repartition\(1\)|coalesce\(1\)", "Single-partition writes serialise output; size files to ~128 MB instead."),
    (r"crossJoin|CROSS JOIN", "Cross joins explode row counts; confirm this is intentional and bounded."),
    (r"\.toPandas\(\)", "toPandas() materialises data on the driver; keep processing distributed."),
    (r"except\s*:\s*(pass|#)", "Bare except/pass swallows failures silently; log and re-raise."),
    (r"print\(", "Use structured logging instead of print() in production pipelines."),
]


class CodeReviewOptimizationAgent(BaseAgent):
    """Static review: validation.py checks + rule-based optimization hints."""

    name = "code_review_optimization"

    def run(self, request: CodeReviewInput) -> CodeReviewOutput:
        files = list(request.files)
        if request.code is not None:
            files.append(GeneratedFile(name=request.file_name, content=request.code))
        issues = validate_package(files) if files else []
        suggestions: list[str] = []
        for generated in files:
            for pattern, suggestion in _REVIEW_PATTERNS:
                if re.search(pattern, generated.content, flags=re.IGNORECASE):
                    suggestions.append(f"{generated.name}: {suggestion}")
            if generated.name.endswith(".py") and "get_secret" not in generated.content \
                    and "environ" not in generated.content and "jdbc" in generated.content.lower():
                suggestions.append(f"{generated.name}: JDBC access without an obvious secret-reference "
                                   "lookup; confirm credentials come from the environment/secret scope.")
        if not files:
            suggestions.append("No code supplied to review.")
        method = "rule_based"
        advice = _llm_advice(self.llm_client,
                             "Review this generated pipeline code for correctness and performance "
                             "risks, one paragraph:\n" + "\n".join(f.content[:4000] for f in files))
        if advice:
            method = "llm"
            suggestions.append(f"LLM advisory (verify before acting): {advice[:1000]}")
        return CodeReviewOutput(issues=issues, suggestions=suggestions, method=method)


# --------------------------------------------------------------------------
# 13. Testing
# --------------------------------------------------------------------------

class TestingAgent(BaseAgent):
    """Generate test_pipeline.py (synthetic-data labelled, Spark-optional)."""

    name = "testing"

    def run(self, request: CodeGenerationInput) -> CodeGenerationOutput:
        code = generate_test_code(request.spec)
        issues = validate_python_code(code, "test_pipeline.py")
        return CodeGenerationOutput(
            files=[GeneratedFile(name="test_pipeline.py", content=code)], code=code,
            warnings=[i.message for i in issues])


# --------------------------------------------------------------------------
# 14. Deployment
# --------------------------------------------------------------------------

class DeploymentOutput(BaseModel):
    method: str = "rule_based"
    deployment_instructions: str
    files: list[GeneratedFile] = Field(default_factory=list)
    checklist: list[str] = Field(default_factory=list)


class DeploymentAgent(BaseAgent):
    """Produce deployment instructions + the orchestration artefact."""

    name = "deployment"

    def run(self, request: CodeGenerationInput) -> DeploymentOutput:
        instructions = generate_deployment_instructions(request.spec)
        orchestration = generate_orchestration_file(request.spec)
        return DeploymentOutput(
            deployment_instructions=instructions,
            files=[GeneratedFile(name="deployment_instructions.md", content=instructions),
                   orchestration],
            checklist=[
                "Review package + run test_pipeline.py",
                "Provision secret references (never credential literals)",
                "Create destination table from transformation.sql in dev",
                f"Deploy {orchestration.name} to {request.spec.orchestrator} and test-run",
                "Enable schedule; monitor DQ, quarantine, reconciliation on first runs",
            ])


# --------------------------------------------------------------------------
# Registry
# --------------------------------------------------------------------------

AGENT_REGISTRY: dict[str, type[BaseAgent]] = {
    cls.name: cls
    for cls in (
        SourceDiscoveryAgent,
        SourceConnectivityAgent,
        DestinationDiscoveryAgent,
        DestinationConnectivityAgent,
        MetadataDiscoveryAgent,
        SchemaMappingAgent,
        ArchitectureRecommendationAgent,
        PySparkCodeGenerationAgent,
        SqlGenerationAgent,
        PipelineOrchestrationAgent,
        DataQualityAgent,
        CodeReviewOptimizationAgent,
        TestingAgent,
        DeploymentAgent,
    )
}
