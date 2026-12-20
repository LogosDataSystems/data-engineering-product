"""Typed data models shared by the agent layer and code generation service.

These models are the contract other backend code depends on: field names and
defaults here must not change without updating every consumer.
"""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field


class SchemaColumn(BaseModel):
    """One column of a source or destination schema."""

    name: str
    data_type: str
    nullable: bool = True
    is_primary_key: bool = False


class ColumnMapping(BaseModel):
    """How one source column lands in the destination."""

    source_column: str
    destination_column: str
    source_type: str
    destination_type: str
    transformation: str | None = None


class DataQualityRule(BaseModel):
    """A single data-quality check to run against loaded/staged data.

    ``rule_type`` examples: ``not_null``, ``unique``, ``row_count``,
    ``freshness``, ``range``, ``referential``. ``threshold`` semantics depend
    on the rule type (e.g. minimum row count, max null fraction, max age in
    hours for freshness). ``failure_action`` is what the generated pipeline
    does on failure: ``quarantine`` (default), ``fail``, or ``warn``.
    """

    rule_type: str
    column: str | None = None
    threshold: float | None = None
    failure_action: str = "quarantine"


class PipelineSpec(BaseModel):
    """Complete, self-contained description of one pipeline to generate."""

    pipeline_name: str
    source_system: str
    destination_system: str
    source_table: str
    destination_table: str
    columns: list[SchemaColumn] = Field(default_factory=list)
    mappings: list[ColumnMapping] = Field(default_factory=list)
    load_strategy: Literal["full", "incremental", "cdc", "streaming"] = "full"
    scd_type: int = 1
    watermark_column: str | None = None
    primary_keys: list[str] = Field(default_factory=list)
    orchestrator: Literal["airflow", "databricks", "adf", "glue", "prefect"] = "airflow"
    sql_dialect: str = "snowflake"
    schedule: str = "0 2 * * *"
    dq_rules: list[DataQualityRule] = Field(default_factory=list)
    industry_context: str | None = None
    # CDC compaction guardrails (see generation.py): a compacted change feed
    # has already collapsed intermediate row versions, so without the raw
    # event log a reconciliation control-total gate plus an explicit risk
    # sign-off are required before the load may proceed.
    source_is_compacted_feed: bool = False
    event_log_available: bool = False
    risk_signoff: str | None = None


class GeneratedFile(BaseModel):
    """One generated artefact: a file name and its full text content."""

    name: str
    content: str


class ValidationIssue(BaseModel):
    """One validation finding. ``severity`` is ``error``, ``warning`` or ``info``."""

    severity: str
    message: str
    file: str | None = None


class GenerationResult(BaseModel):
    """A generated package plus every validation issue found in it."""

    files: list[GeneratedFile]
    validation: list[ValidationIssue] = Field(default_factory=list)


class ArchitectureRecommendation(BaseModel):
    """ETL / ELT / Streaming / Hybrid recommendation with its justification."""

    architecture: str
    reasoning: list[str]
    alternative: str
    limitations: list[str]


class SchemaMappingResult(BaseModel):
    """Column mappings plus warnings for anything lossy, missing or risky."""

    mappings: list[ColumnMapping]
    warnings: list[str]
