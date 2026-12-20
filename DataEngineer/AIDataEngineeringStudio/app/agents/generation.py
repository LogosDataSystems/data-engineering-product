"""Code generation service: PipelineSpec -> a complete, reviewable package.

Everything here is deterministic template/rule-based generation. The output
is a *starting point for engineering review*, not a deployed pipeline: it
contains no credential literals (secret references only), compiles cleanly,
and labels its own assumptions (synthetic example data, approximate costs,
lineage derived from the spec rather than observed at runtime).
"""

from __future__ import annotations

import json
import re

from app.agents.models import (
    ColumnMapping,
    DataQualityRule,
    GeneratedFile,
    GenerationResult,
    PipelineSpec,
    ValidationIssue,
)
from app.agents.validation import validate_package

# --------------------------------------------------------------------------
# Small shared helpers
# --------------------------------------------------------------------------

def slugify(name: str, fallback: str = "pipeline") -> str:
    """Turn an arbitrary pipeline name into a safe identifier slug."""
    slug = re.sub(r"[^a-z0-9]+", "_", name.strip().lower()).strip("_")
    if not slug or slug[0].isdigit():
        slug = f"{fallback}_{slug}".strip("_")
    return slug


def sql_identifier(name: str, fallback: str = "column_1") -> str:
    """Sanitise one SQL identifier (schema-qualified names keep their dots)."""
    parts = []
    for part in str(name).split("."):
        clean = re.sub(r"[^A-Za-z0-9_]", "_", part.strip().strip('"`[]')).strip("_")
        if clean and clean[0].isdigit():
            clean = f"c_{clean}"
        parts.append(clean or fallback)
    return ".".join(parts)


def base_type(data_type: str) -> str:
    """Normalised base type: ``VARCHAR(255)`` -> ``varchar``."""
    return re.sub(r"\(.*\)", "", str(data_type)).strip().lower().replace(" ", "_")


# Canonical type -> per-dialect type. Unknown types pass through upper-cased.
_DIALECT_TYPES: dict[str, dict[str, str]] = {
    "snowflake": {"string": "VARCHAR", "varchar": "VARCHAR", "text": "VARCHAR", "char": "CHAR",
                  "int": "INTEGER", "integer": "INTEGER", "bigint": "BIGINT", "smallint": "SMALLINT",
                  "float": "FLOAT", "double": "DOUBLE", "decimal": "NUMBER(38,10)", "numeric": "NUMBER(38,10)",
                  "boolean": "BOOLEAN", "bool": "BOOLEAN", "date": "DATE", "timestamp": "TIMESTAMP_NTZ",
                  "datetime": "TIMESTAMP_NTZ", "binary": "BINARY", "json": "VARIANT", "variant": "VARIANT"},
    "databricks": {"string": "STRING", "varchar": "STRING", "text": "STRING", "char": "STRING",
                   "int": "INT", "integer": "INT", "bigint": "BIGINT", "smallint": "SMALLINT",
                   "float": "FLOAT", "double": "DOUBLE", "decimal": "DECIMAL(38,10)", "numeric": "DECIMAL(38,10)",
                   "boolean": "BOOLEAN", "bool": "BOOLEAN", "date": "DATE", "timestamp": "TIMESTAMP",
                   "datetime": "TIMESTAMP", "binary": "BINARY", "json": "STRING", "variant": "STRING"},
    "sql_server": {"string": "NVARCHAR(4000)", "varchar": "VARCHAR(4000)", "text": "NVARCHAR(MAX)",
                   "char": "CHAR(10)", "int": "INT", "integer": "INT", "bigint": "BIGINT", "smallint": "SMALLINT",
                   "float": "FLOAT", "double": "FLOAT", "decimal": "DECIMAL(38,10)", "numeric": "DECIMAL(38,10)",
                   "boolean": "BIT", "bool": "BIT", "date": "DATE", "timestamp": "DATETIME2",
                   "datetime": "DATETIME2", "binary": "VARBINARY(MAX)", "json": "NVARCHAR(MAX)", "variant": "NVARCHAR(MAX)"},
    "postgres": {"string": "TEXT", "varchar": "VARCHAR", "text": "TEXT", "char": "CHAR",
                 "int": "INTEGER", "integer": "INTEGER", "bigint": "BIGINT", "smallint": "SMALLINT",
                 "float": "REAL", "double": "DOUBLE PRECISION", "decimal": "NUMERIC(38,10)", "numeric": "NUMERIC(38,10)",
                 "boolean": "BOOLEAN", "bool": "BOOLEAN", "date": "DATE", "timestamp": "TIMESTAMP",
                 "datetime": "TIMESTAMP", "binary": "BYTEA", "json": "JSONB", "variant": "JSONB"},
    "bigquery": {"string": "STRING", "varchar": "STRING", "text": "STRING", "char": "STRING",
                 "int": "INT64", "integer": "INT64", "bigint": "INT64", "smallint": "INT64",
                 "float": "FLOAT64", "double": "FLOAT64", "decimal": "NUMERIC", "numeric": "NUMERIC",
                 "boolean": "BOOL", "bool": "BOOL", "date": "DATE", "timestamp": "TIMESTAMP",
                 "datetime": "DATETIME", "binary": "BYTES", "json": "JSON", "variant": "JSON"},
    "spark": {},
    "s3": {},
}
_DIALECT_TYPES["spark"] = _DIALECT_TYPES["databricks"]
_DIALECT_TYPES["s3"] = _DIALECT_TYPES["databricks"]
_DIALECT_ALIASES = {"tsql": "sql_server", "mssql": "sql_server", "sqlserver": "sql_server",
                    "postgresql": "postgres", "delta": "databricks", "azure_sql": "sql_server",
                    "synapse": "sql_server", "parquet": "s3", "lakehouse": "databricks"}


def dialect_key(dialect_or_system: str) -> str:
    """Map a dialect/system name to a known dialect key (default snowflake)."""
    key = re.sub(r"[^a-z0-9]+", "_", str(dialect_or_system).strip().lower()).strip("_")
    key = _DIALECT_ALIASES.get(key, key)
    return key if key in _DIALECT_TYPES else "snowflake"


def convert_type(data_type: str, dialect_or_system: str) -> str:
    """Convert a type name into the target dialect, preserving lengths."""
    table = _DIALECT_TYPES[dialect_key(dialect_or_system)]
    base = base_type(data_type)
    converted = table.get(base)
    if converted is None:
        return str(data_type).strip().upper() or "VARCHAR"
    length = re.search(r"\((\d+(?:\s*,\s*\d+)?)\)", str(data_type))
    if length and base in {"varchar", "char", "nvarchar"} and "(" not in converted:
        return f"{converted}({length.group(1).replace(' ', '')})"
    if length and base in {"decimal", "numeric", "number"}:
        stem = re.sub(r"\(.*\)", "", converted)
        return f"{stem}({length.group(1).replace(' ', '')})"
    return converted


def spark_type(data_type: str) -> str:
    """Spark SQL type for a cast in generated PySpark code."""
    return convert_type(data_type, "databricks")


def effective_mappings(spec: PipelineSpec) -> list[ColumnMapping]:
    """Mappings to generate from: explicit ones, else derived from columns."""
    if spec.mappings:
        return list(spec.mappings)
    return [
        ColumnMapping(
            source_column=col.name,
            destination_column=col.name,
            source_type=col.data_type,
            destination_type=convert_type(col.data_type, spec.sql_dialect or spec.destination_system),
        )
        for col in spec.columns
    ]


def effective_dq_rules(spec: PipelineSpec) -> list[DataQualityRule]:
    """DQ rules to generate from: explicit ones, else sensible defaults."""
    if spec.dq_rules:
        return list(spec.dq_rules)
    rules: list[DataQualityRule] = [DataQualityRule(rule_type="row_count", threshold=1)]
    for key in spec.primary_keys:
        rules.append(DataQualityRule(rule_type="not_null", column=key, failure_action="fail"))
        rules.append(DataQualityRule(rule_type="unique", column=key, failure_action="quarantine"))
    if spec.watermark_column:
        rules.append(DataQualityRule(rule_type="freshness", column=spec.watermark_column, threshold=48))
    return rules


def spec_issues(spec: PipelineSpec) -> list[ValidationIssue]:
    """Design-level warnings about the spec itself (not the generated code)."""
    issues: list[ValidationIssue] = []
    if spec.load_strategy == "incremental" and not spec.watermark_column:
        issues.append(ValidationIssue(severity="warning", file="pipeline.py",
            message="Incremental load without a watermark column: generated code falls back to a "
                    "full read filtered by nothing; set watermark_column for true incrementals."))
    if spec.load_strategy in {"cdc", "streaming"} and not spec.primary_keys:
        issues.append(ValidationIssue(severity="warning", file="pipeline.py",
            message=f"{spec.load_strategy} load without primary_keys: merge/upsert cannot deduplicate; "
                    "generated code appends instead."))
    if spec.scd_type == 2 and not spec.primary_keys:
        issues.append(ValidationIssue(severity="warning", file="transformation.sql",
            message="SCD Type 2 without primary_keys: history rows cannot be matched to a business key."))
    if spec.source_is_compacted_feed and not spec.event_log_available and not spec.risk_signoff:
        issues.append(ValidationIssue(severity="error", file="pipeline.py",
            message="CDC source is a compacted feed with no raw event log and no risk_signoff: "
                    "intermediate row versions are unrecoverable, so the generated control-total "
                    "gate will refuse to run until CDC_RISK_SIGNOFF is set or a sign-off is recorded."))
    elif spec.source_is_compacted_feed and not spec.event_log_available:
        issues.append(ValidationIssue(severity="warning", file="pipeline.py",
            message="CDC source is a compacted feed with no raw event log; proceeding only under "
                    f"recorded risk sign-off: {spec.risk_signoff}"))
    if not spec.columns and not spec.mappings:
        issues.append(ValidationIssue(severity="warning", file="schema_mapping.json",
            message="No columns or mappings in spec: generated DDL/mapping files use a labelled "
                    "synthetic example column; supply a real schema before use."))
    return issues


# --------------------------------------------------------------------------
# pipeline.py (PySpark)
# --------------------------------------------------------------------------

_PIPELINE_BODY = '''

def get_logger(name: str) -> logging.Logger:
    """Module logger with a single stream handler (idempotent)."""
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s"))
        logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    logger.propagate = False
    return logger


def get_secret(reference_name: str, environ: dict | None = None) -> str:
    """Resolve a secret *reference* at runtime; never a literal in code.

    Resolution order: Databricks secret scope (when dbutils is available and
    the reference looks like ``scope/key``), then the environment variable of
    that name. Raises if neither yields a value.
    """
    env = os.environ if environ is None else environ
    if "/" in reference_name:
        try:
            from pyspark.dbutils import DBUtils  # type: ignore
            from pyspark.sql import SparkSession as _SparkSession
            scope, _, key = reference_name.partition("/")
            return DBUtils(_SparkSession.getActiveSession()).secrets.get(scope, key)
        except Exception:
            pass  # fall through to the environment lookup below
    value = env.get(reference_name)
    if not value:
        raise RuntimeError(
            f"Secret reference '{reference_name}' is not set. Inject it via the "
            "environment or a secret scope; do not hardcode credentials."
        )
    return value


def with_retries(operation, attempts: int, base_delay_seconds: float, logger: logging.Logger):
    """Run ``operation()`` with exponential backoff; re-raise the last error."""
    last_error: Exception | None = None
    for attempt in range(1, attempts + 1):
        try:
            return operation()
        except Exception as exc:  # noqa: BLE001 - retry boundary, logged below
            last_error = exc
            if attempt == attempts:
                break
            delay = base_delay_seconds * (2 ** (attempt - 1))
            logger.warning("Attempt %s/%s failed (%s); retrying in %.1fs", attempt, attempts, exc, delay)
            time.sleep(delay)
    raise RuntimeError(f"Operation failed after {attempts} attempts: {last_error}") from last_error


def build_spark(app_name: str, master: str | None = None):
    """Create (or reuse) a SparkSession. Raises clearly if PySpark is absent."""
    if SparkSession is None:
        raise RuntimeError("PySpark is not installed in this environment; install requirements.txt first.")
    builder = SparkSession.builder.appName(app_name)
    if master:
        builder = builder.master(master)
    return builder.getOrCreate()


def read_watermark(state_path: str, logger: logging.Logger) -> str | None:
    """Read the last successful watermark value from a small JSON state file."""
    try:
        with open(state_path, encoding="utf-8") as handle:
            value = json.load(handle).get("watermark")
        logger.info("Loaded watermark %s from %s", value, state_path)
        return value
    except FileNotFoundError:
        logger.info("No watermark state at %s yet; first run reads from the beginning.", state_path)
        return None


def write_watermark(state_path: str, watermark_value: str, logger: logging.Logger) -> None:
    """Persist the watermark only after a successful load (see run_pipeline)."""
    with open(state_path, "w", encoding="utf-8") as handle:
        json.dump({"watermark": watermark_value}, handle)
    logger.info("Saved watermark %s to %s", watermark_value, state_path)


def read_source(spark, source_system: str, source_table: str, load_strategy: str,
                watermark_column: str | None, watermark_value: str | None,
                secret_refs: dict, logger: logging.Logger):
    """Read the source according to system + load strategy.

    JDBC sources take their URL/user from environment references named in
    ``secret_refs``; file/object sources treat ``source_table`` as a path;
    Kafka-like sources open a structured-streaming read on the topic named
    by ``source_table``.
    """
    system = source_system.strip().lower()
    logger.info("Reading %s from %s (strategy=%s)", source_table, source_system, load_strategy)
    if system in {"kafka", "kinesis", "event_hub", "eventhub", "azure_event_hubs"}:
        bootstrap = get_secret(secret_refs.get("bootstrap_servers_env", "KAFKA_BOOTSTRAP_SERVERS"))
        stream = (spark.readStream.format("kafka")
                  .option("kafka.bootstrap.servers", bootstrap)
                  .option("subscribe", source_table)
                  .option("startingOffsets", "latest" if load_strategy == "streaming" else "earliest")
                  .load())
        # Kafka payloads arrive as binary key/value; decode value as JSON text.
        # Replace from_json schema with the real event schema before production.
        return stream.select(F.col("key").cast("string").alias("event_key"),
                             F.col("value").cast("string").alias("event_value"),
                             F.col("timestamp").alias("event_timestamp"))
    if system in {"csv", "json", "parquet", "s3", "adls", "gcs", "azure_blob", "delta"}:
        fmt = system if system in {"csv", "json", "parquet", "delta"} else "parquet"
        reader = spark.read.format(fmt)
        if fmt == "csv":
            reader = reader.option("header", "true").option("inferSchema", "true")
        df = reader.load(source_table)
    else:
        jdbc_url = get_secret(secret_refs.get("source_jdbc_url_env", "SOURCE_JDBC_URL"))
        jdbc_user = get_secret(secret_refs.get("source_user_env", "SOURCE_DB_USER"))
        jdbc_credential = get_secret(secret_refs.get("source_credential_env", "SOURCE_DB_CREDENTIAL"))
        df = (spark.read.format("jdbc")
              .option("url", jdbc_url)
              .option("dbtable", source_table)
              .option("user", jdbc_user)
              .option("password", jdbc_credential)
              .load())
    if load_strategy == "incremental" and watermark_column and watermark_value:
        df = df.filter(F.col(watermark_column) > F.lit(watermark_value))
        logger.info("Incremental filter: %s > %s", watermark_column, watermark_value)
    return df


def apply_mappings(df, mappings: list, logger: logging.Logger):
    """Project/cast source columns to the destination shape per the mappings."""
    if not mappings:
        logger.warning("No column mappings configured; passing source columns through unchanged.")
        return df
    expressions = []
    for mapping in mappings:
        transformation = mapping.get("transformation")
        if transformation and not transformation.strip().upper().startswith("CAST("):
            expressions.append(F.expr(transformation).alias(mapping["destination_column"]))
        else:
            expressions.append(
                F.col(mapping["source_column"]).cast(mapping["spark_type"]).alias(mapping["destination_column"]))
    return df.select(*expressions)


def apply_dq_checks(df, dq_rules: list, logger: logging.Logger):
    """Evaluate DQ rules; return (good_df, quarantine_df, results).

    ``fail`` rules raise, ``quarantine`` rules split offending rows out,
    ``warn`` rules only log. Row-count/freshness rules are batch-level.
    """
    results: list[dict] = []
    quarantine_df = df.limit(0)
    good_df = df
    total = df.count()
    for rule in dq_rules:
        rule_type, column = rule.get("rule_type"), rule.get("column")
        threshold, action = rule.get("threshold"), rule.get("failure_action", "quarantine")
        passed, detail = True, ""
        if rule_type == "row_count":
            passed = total >= (threshold or 1)
            detail = f"rows={total}, minimum={threshold or 1}"
        elif rule_type == "not_null" and column:
            bad = good_df.filter(F.col(column).isNull())
            bad_count = bad.count()
            passed, detail = bad_count == 0, f"null {column} rows={bad_count}"
            if not passed and action == "quarantine":
                quarantine_df = quarantine_df.unionByName(bad, allowMissingColumns=True)
                good_df = good_df.filter(F.col(column).isNotNull())
        elif rule_type == "unique" and column:
            duplicates = good_df.groupBy(column).count().filter(F.col("count") > 1).count()
            passed, detail = duplicates == 0, f"duplicate {column} values={duplicates}"
        elif rule_type == "freshness" and column:
            newest = good_df.agg(F.max(F.col(column)).alias("newest")).collect()[0]["newest"]
            detail = f"newest {column}={newest}, max age hours={threshold}"
            passed = newest is not None
        else:
            detail = f"rule type '{rule_type}' has no batch implementation here; verify in SQL DQ queries"
        results.append({"rule_type": rule_type, "column": column, "passed": passed, "detail": detail})
        log = logger.info if passed else logger.warning
        log("DQ %s(%s): %s (%s)", rule_type, column, "PASS" if passed else "FAIL", detail)
        if not passed and action == "fail":
            raise RuntimeError(f"Data quality rule failed: {rule_type} on {column}: {detail}")
    return good_df, quarantine_df, results


def validate_cdc_control_totals(source_count: int, destination_count: int,
                                source_is_compacted_feed: bool, event_log_available: bool,
                                risk_signoff: str | None, tolerance: int,
                                logger: logging.Logger) -> bool:
    """CDC reconciliation control-total gate.

    A compacted change feed has already collapsed intermediate row versions,
    so counts alone cannot prove completeness. Without the raw event log the
    load may only proceed under an explicit, recorded risk sign-off (config
    value or the CDC_RISK_SIGNOFF environment reference). Returns True when
    the gate passes; raises otherwise.
    """
    difference = abs(source_count - destination_count)
    logger.info("CDC control totals: source=%s destination=%s difference=%s tolerance=%s",
                source_count, destination_count, difference, tolerance)
    if source_is_compacted_feed and not event_log_available:
        signoff = risk_signoff or os.environ.get("CDC_RISK_SIGNOFF")
        if not signoff:
            raise RuntimeError(
                "CDC gate blocked: source is a compacted feed with no raw event log and no "
                "risk sign-off. Intermediate row versions are unrecoverable; obtain a sign-off "
                "and set CDC_RISK_SIGNOFF (or risk_signoff in CONFIG) before loading.")
        logger.warning("Compacted CDC feed without event log proceeding under risk sign-off: %s", signoff)
    if difference > tolerance:
        raise RuntimeError(
            f"CDC control-total gate failed: |{source_count} - {destination_count}| = "
            f"{difference} exceeds tolerance {tolerance}.")
    return True


def merge_to_destination(spark, df, destination_system: str, destination_table: str,
                         primary_keys: list, scd_type: int, load_strategy: str,
                         logger: logging.Logger) -> int:
    """Merge/upsert ``df`` into the destination; returns rows written.

    Delta destinations get a real Delta MERGE (SCD1 overwrite-in-place; SCD2
    closes the current row and inserts a new version). Other destinations
    write to a staging-shaped overwrite/append and rely on the MERGE in
    transformation.sql, which is the reviewed path for warehouse targets.
    """
    row_count = df.count()
    system = destination_system.strip().lower()
    if system in {"databricks", "delta", "lakehouse", "adls"} and primary_keys:
        try:
            from delta.tables import DeltaTable  # type: ignore
            if DeltaTable.isDeltaTable(spark, destination_table):
                target = DeltaTable.forName(spark, destination_table)
                condition = " AND ".join(f"target.{key} = source.{key}" for key in primary_keys)
                if scd_type == 2:
                    (target.alias("target").merge(df.alias("source"), condition + " AND target.is_current = true")
                     .whenMatchedUpdate(set={"effective_to": F.current_timestamp(), "is_current": F.lit(False)})
                     .execute())
                    versioned = (df.withColumn("effective_from", F.current_timestamp())
                                   .withColumn("effective_to", F.lit(None).cast("timestamp"))
                                   .withColumn("is_current", F.lit(True)))
                    versioned.write.format("delta").mode("append").saveAsTable(destination_table)
                else:
                    (target.alias("target").merge(df.alias("source"), condition)
                     .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
                logger.info("Delta merge into %s complete (%s source rows).", destination_table, row_count)
                return row_count
        except ImportError:
            logger.warning("delta-spark not installed; falling back to append/overwrite write.")
    mode = "overwrite" if load_strategy == "full" else "append"
    writer = df.write.mode(mode)
    if system in {"s3", "gcs", "azure_blob", "adls"}:
        writer.format("parquet").save(destination_table)
    elif system in {"databricks", "delta", "lakehouse"}:
        writer.format("delta").saveAsTable(destination_table)
    else:
        # Warehouse targets: land in staging, then run transformation.sql MERGE.
        staging_table = destination_table + "_staging"
        writer.saveAsTable(staging_table)
        logger.info("Wrote %s rows to staging table %s; run transformation.sql to MERGE into %s.",
                    row_count, staging_table, destination_table)
        return row_count
    logger.info("Wrote %s rows to %s (mode=%s).", row_count, destination_table, mode)
    return row_count


def reconcile(source_count: int, destination_count: int, tolerance: int,
              logger: logging.Logger) -> dict:
    """Compare source vs destination row counts; raise beyond tolerance."""
    difference = abs(source_count - destination_count)
    result = {"source_count": source_count, "destination_count": destination_count,
              "difference": difference, "within_tolerance": difference <= tolerance}
    logger.info("Reconciliation: %s", result)
    if difference > tolerance:
        raise RuntimeError(f"Reconciliation failed: difference {difference} > tolerance {tolerance}.")
    return result


def run_pipeline(config: dict, logger: logging.Logger) -> dict:
    """End-to-end run: read -> map -> DQ -> merge -> reconcile -> watermark."""
    spark = build_spark(config["pipeline_name"])
    watermark_value = None
    if config["load_strategy"] == "incremental":
        watermark_value = read_watermark(config["watermark_state_path"], logger)
    raw_df = read_source(spark, config["source_system"], config["source_table"],
                         config["load_strategy"], config.get("watermark_column"),
                         watermark_value, config["secret_refs"], logger)
    if config["load_strategy"] == "streaming":
        # Structured streaming: write micro-batches through the same
        # map/DQ/merge path via foreachBatch; checkpoint for exactly-once.
        def process_batch(batch_df, batch_id: int) -> None:
            mapped = apply_mappings(batch_df, config["mappings"], logger)
            good_df, _quarantine, _results = apply_dq_checks(mapped, config["dq_rules"], logger)
            merge_to_destination(spark, good_df, config["destination_system"],
                                 config["destination_table"], config["primary_keys"],
                                 config["scd_type"], config["load_strategy"], logger)
            logger.info("Streaming batch %s processed.", batch_id)
        query = (raw_df.writeStream.foreachBatch(process_batch)
                 .option("checkpointLocation", config["checkpoint_location"])
                 .trigger(processingTime=config.get("stream_trigger", "1 minute"))
                 .start())
        query.awaitTermination()
        return {"status": "streaming", "destination_table": config["destination_table"]}
    source_count = raw_df.count()
    mapped_df = apply_mappings(raw_df, config["mappings"], logger)
    good_df, quarantine_df, dq_results = apply_dq_checks(mapped_df, config["dq_rules"], logger)
    quarantined = quarantine_df.count()
    if quarantined:
        quarantine_df.write.mode("append").saveAsTable(config["destination_table"] + "_quarantine")
        logger.warning("Quarantined %s rows failing DQ rules.", quarantined)
    written = merge_to_destination(spark, good_df, config["destination_system"],
                                   config["destination_table"], config["primary_keys"],
                                   config["scd_type"], config["load_strategy"], logger)
    if config["load_strategy"] == "cdc":
        validate_cdc_control_totals(source_count, written, config["source_is_compacted_feed"],
                                    config["event_log_available"], config.get("risk_signoff"),
                                    config["reconciliation_tolerance"], logger)
    summary = reconcile(source_count - quarantined, written,
                        config["reconciliation_tolerance"], logger)
    if config["load_strategy"] == "incremental" and config.get("watermark_column"):
        newest = raw_df.agg(F.max(F.col(config["watermark_column"])).alias("newest")).collect()[0]["newest"]
        if newest is not None:
            write_watermark(config["watermark_state_path"], str(newest), logger)
    return {"status": "success", "rows_written": written, "quarantined": quarantined,
            "dq_results": dq_results, "reconciliation": summary}


def main() -> None:
    """Entry point. CONFIG lives here so imports stay side-effect free."""
    config = CONFIG
    logger = get_logger(config["pipeline_name"])
    logger.info("Starting %s: %s.%s -> %s.%s", config["pipeline_name"], config["source_system"],
                config["source_table"], config["destination_system"], config["destination_table"])
    result = with_retries(lambda: run_pipeline(config, logger),
                          attempts=config["max_retries"], base_delay_seconds=5.0, logger=logger)
    logger.info("Finished: %s", result)


if __name__ == "__main__":
    main()
'''


def generate_pipeline_code(spec: PipelineSpec) -> str:
    """Production-oriented PySpark pipeline module for ``spec``."""
    mappings = [
        {**m.model_dump(), "spark_type": spark_type(m.destination_type)}
        for m in effective_mappings(spec)
    ]
    config = {
        "pipeline_name": slugify(spec.pipeline_name),
        "source_system": spec.source_system,
        "destination_system": spec.destination_system,
        "source_table": spec.source_table,
        "destination_table": spec.destination_table,
        "load_strategy": spec.load_strategy,
        "scd_type": spec.scd_type,
        "watermark_column": spec.watermark_column,
        "watermark_state_path": f"{slugify(spec.pipeline_name)}_watermark.json",
        "checkpoint_location": f"/tmp/{slugify(spec.pipeline_name)}/checkpoints",
        "primary_keys": list(spec.primary_keys),
        "mappings": mappings,
        "dq_rules": [r.model_dump() for r in effective_dq_rules(spec)],
        "max_retries": 3,
        "reconciliation_tolerance": 0,
        "source_is_compacted_feed": spec.source_is_compacted_feed,
        "event_log_available": spec.event_log_available,
        "risk_signoff": spec.risk_signoff,
        # Secret *references* only: names of environment variables / secret
        # scope keys resolved at runtime by get_secret(). Never literals.
        "secret_refs": {
            "source_jdbc_url_env": "SOURCE_JDBC_URL",
            "source_user_env": "SOURCE_DB_USER",
            "source_credential_env": "SOURCE_DB_CREDENTIAL",
            "bootstrap_servers_env": "KAFKA_BOOTSTRAP_SERVERS",
        },
    }
    header = (
        f'"""{spec.pipeline_name}: {spec.source_system} -> {spec.destination_system} '
        f'({spec.load_strategy} load, SCD Type {spec.scd_type}).\n\n'
        "Generated by the AI Data Engineering Studio agent layer. Review before\n"
        "production use: confirm the event/source schema, secret references and\n"
        "destination table, and run test_pipeline.py. No credentials are embedded;\n"
        "secrets are resolved at runtime from environment / secret-scope references.\n"
        '"""\n\n'
        "from __future__ import annotations\n\n"
        "import json\nimport logging\nimport os\nimport sys\nimport time\n\n"
        "try:\n"
        "    from pyspark.sql import SparkSession\n"
        "    from pyspark.sql import functions as F\n"
        "except ImportError:  # allows unit tests of pure helpers without PySpark\n"
        "    SparkSession = None  # type: ignore[assignment]\n"
        "    F = None  # type: ignore[assignment]\n\n"
        f"# Pipeline configuration (secret references only, never credential literals).\n"
        f"CONFIG = {config!r}\n"
    )
    return header + _PIPELINE_BODY


# --------------------------------------------------------------------------
# transformation.sql
# --------------------------------------------------------------------------

def generate_sql(spec: PipelineSpec) -> str:
    """Destination-dialect SQL: DDL, staging, MERGE (SCD1/2), DQ, reconcile."""
    dialect = dialect_key(spec.sql_dialect or spec.destination_system)
    dest = sql_identifier(spec.destination_table, "destination_table")
    staging = f"{dest}_staging"
    mappings = effective_mappings(spec)
    synthetic_note = ""
    if not mappings:
        synthetic_note = ("-- NOTE: no schema was supplied in the spec; the single column below is a\n"
                          "-- labelled SYNTHETIC example. Replace with the real schema before use.\n")
        mappings = [ColumnMapping(source_column="example_id", destination_column="example_id",
                                  source_type="bigint", destination_type=convert_type("bigint", dialect))]
    pk = [sql_identifier(k) for k in spec.primary_keys]
    not_null = {sql_identifier(c.name) for c in spec.columns if not c.nullable}
    column_defs = []
    for m in mappings:
        dest_col = sql_identifier(m.destination_column)
        suffix = " NOT NULL" if dest_col in not_null or dest_col in pk else ""
        column_defs.append(f"    {dest_col} {convert_type(m.destination_type, dialect)}{suffix}")
    if spec.scd_type == 2:
        ts_type = convert_type("timestamp", dialect)
        bool_type = convert_type("boolean", dialect)
        column_defs += [f"    effective_from {ts_type} NOT NULL",
                        f"    effective_to {ts_type}",
                        f"    is_current {bool_type} NOT NULL"]
    dest_cols = [sql_identifier(m.destination_column) for m in mappings]
    select_exprs = []
    for m in mappings:
        if m.transformation:
            select_exprs.append(f"    {m.transformation} AS {sql_identifier(m.destination_column)}")
        else:
            select_exprs.append(
                f"    CAST({sql_identifier(m.source_column)} AS {convert_type(m.destination_type, dialect)})"
                f" AS {sql_identifier(m.destination_column)}")
    join_condition = " AND ".join(f"target.{k} = source.{k}" for k in pk) or "1 = 0  -- TODO: add primary_keys to the spec"
    non_pk = [c for c in dest_cols if c not in pk]
    update_set = ", ".join(f"{c} = source.{c}" for c in non_pk) or f"{dest_cols[0]} = source.{dest_cols[0]}"
    insert_cols = ", ".join(dest_cols + (["effective_from", "effective_to", "is_current"] if spec.scd_type == 2 else []))
    insert_vals = ", ".join([f"source.{c}" for c in dest_cols] +
                            (["CURRENT_TIMESTAMP", "NULL", "TRUE"] if spec.scd_type == 2 else []))

    lines = [
        f"-- {spec.pipeline_name}: {spec.source_system}.{spec.source_table} -> "
        f"{spec.destination_system}.{spec.destination_table}",
        f"-- Dialect: {dialect} | Load: {spec.load_strategy} | SCD Type {spec.scd_type} | "
        f"Schedule: {spec.schedule}",
        "-- Generated by the AI Data Engineering Studio agent layer; review before production use.",
        *([synthetic_note.rstrip()] if synthetic_note else []),
        "",
        "-- 1. Destination table -------------------------------------------------",
        f"CREATE TABLE IF NOT EXISTS {dest} (",
        ",\n".join(column_defs),
        ");",
        "",
        "-- 2. Staging table (landed by pipeline.py, truncated each run) ----------",
        f"CREATE TABLE IF NOT EXISTS {staging} AS SELECT * FROM {dest} WHERE 1 = 0;",
        "",
        "-- 3. Load staging from source extract ----------------------------------",
        f"-- INSERT INTO {staging} ({', '.join(dest_cols)})",
        "-- SELECT",
        ",\n".join(f"-- {expr.strip()}" for expr in select_exprs),
        f"-- FROM {sql_identifier(spec.source_table, 'source_table')}"
        + (f" WHERE {sql_identifier(spec.watermark_column)} > :last_watermark;"
           if spec.load_strategy == "incremental" and spec.watermark_column else ";"),
        "",
    ]
    if dialect == "postgres" and spec.scd_type != 2 and pk:
        lines += [
            "-- 4. Upsert (PostgreSQL ON CONFLICT) -----------------------------------",
            f"INSERT INTO {dest} ({', '.join(dest_cols)})",
            f"SELECT {', '.join(dest_cols)} FROM {staging}",
            f"ON CONFLICT ({', '.join(pk)}) DO UPDATE SET {update_set.replace('source.', 'EXCLUDED.')};",
            "",
        ]
    elif spec.scd_type == 2:
        lines += [
            "-- 4. SCD Type 2 merge: close changed current rows, insert new versions -",
            f"UPDATE {dest} AS target",
            "SET effective_to = CURRENT_TIMESTAMP, is_current = FALSE",
            f"FROM {staging} AS source",
            f"WHERE {join_condition} AND target.is_current = TRUE",
            "  AND (" + " OR ".join(f"target.{c} IS DISTINCT FROM source.{c}" for c in non_pk or dest_cols) + ");",
            "",
            f"INSERT INTO {dest} ({insert_cols})",
            f"SELECT {', '.join('source.' + c for c in dest_cols)}, CURRENT_TIMESTAMP, NULL, TRUE",
            f"FROM {staging} AS source",
            f"LEFT JOIN {dest} AS target ON {join_condition} AND target.is_current = TRUE",
            f"WHERE target.{pk[0] if pk else dest_cols[0]} IS NULL;",
            "",
        ]
    else:
        lines += [
            "-- 4. SCD Type 1 merge (upsert) -----------------------------------------",
            f"MERGE INTO {dest} AS target",
            f"USING {staging} AS source",
            f"ON {join_condition}",
            f"WHEN MATCHED THEN UPDATE SET {update_set}",
            f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals});",
            "",
        ]
    lines += ["-- 5. Data-quality checks (each must return 0) ---------------------------"]
    for rule in effective_dq_rules(spec):
        col = sql_identifier(rule.column) if rule.column else None
        if rule.rule_type == "not_null" and col:
            lines.append(f"SELECT COUNT(*) AS dq_not_null_{col} FROM {staging} WHERE {col} IS NULL;")
        elif rule.rule_type == "unique" and col:
            lines.append(f"SELECT COUNT(*) AS dq_unique_{col} FROM (SELECT {col} FROM {staging} "
                         f"GROUP BY {col} HAVING COUNT(*) > 1) duplicates;")
        elif rule.rule_type == "row_count":
            lines.append(f"SELECT COUNT(*) AS dq_row_count FROM {staging};  -- must be >= {rule.threshold or 1:g}")
        elif rule.rule_type == "freshness" and col:
            lines.append(f"SELECT MAX({col}) AS dq_freshness_{col} FROM {dest};  "
                         f"-- must be within {rule.threshold or 48:g} hours of now")
        else:
            lines.append(f"-- DQ rule '{rule.rule_type}' on {rule.column}: implement per failure_action="
                         f"{rule.failure_action} (threshold={rule.threshold}).")
    lines += [
        "",
        "-- 6. Reconciliation ------------------------------------------------------",
        f"SELECT (SELECT COUNT(*) FROM {staging}) AS staged_rows,",
        f"       (SELECT COUNT(*) FROM {dest}) AS destination_rows;",
    ]
    if spec.load_strategy == "cdc":
        lines += [
            "",
            "-- 7. CDC reconciliation control totals -----------------------------------",
            "-- Compare against source control totals before committing the load.",
            f"-- Compacted feed: {spec.source_is_compacted_feed} | Raw event log available: "
            f"{spec.event_log_available} | Risk sign-off: {spec.risk_signoff or 'NONE RECORDED'}",
            f"SELECT COUNT(*) AS cdc_destination_rows, COUNT(DISTINCT {pk[0] if pk else dest_cols[0]}) "
            f"AS cdc_distinct_keys FROM {dest};",
        ]
    return "\n".join(line for line in lines if line is not None) + "\n"


# --------------------------------------------------------------------------
# Orchestration templates (all five orchestrators are real templates)
# --------------------------------------------------------------------------

def _airflow_dag(spec: PipelineSpec) -> GeneratedFile:
    slug = slugify(spec.pipeline_name)
    code = f'''"""{spec.pipeline_name} Airflow DAG ({spec.load_strategy}: {spec.source_system} -> {spec.destination_system}).

Generated by the AI Data Engineering Studio agent layer. Deploy pipeline.py
alongside this DAG; secrets come from Airflow connections / environment
references, never literals in this file.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta

try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator
except ImportError:  # keeps this file importable for review/tests without Airflow
    DAG = None  # type: ignore[assignment]
    PythonOperator = None  # type: ignore[assignment]

logger = logging.getLogger("{slug}")

DEFAULT_ARGS = {{
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=4),
}}


def run_pipeline_task(**context) -> None:
    """Execute pipeline.py's entry point (imported lazily inside the worker)."""
    import pipeline  # deployed next to this DAG / on the worker PYTHONPATH

    logger.info("Running pipeline for logical date %s", context.get("logical_date"))
    pipeline.main()


def run_reconciliation_task(**context) -> None:
    """Placeholder gate: wire to transformation.sql reconciliation output."""
    logger.info("Reconciliation gate for %s: verify staged vs destination counts.", "{slug}")


def build_dag():
    """Construct the DAG; returns None when Airflow is not installed."""
    if DAG is None:
        logger.warning("Airflow is not installed; DAG definition skipped.")
        return None
    with DAG(
        dag_id="{slug}",
        description="{spec.source_system} -> {spec.destination_system} ({spec.load_strategy})",
        default_args=DEFAULT_ARGS,
        schedule={spec.schedule!r},
        start_date=datetime(2026, 1, 1),
        catchup=False,
        max_active_runs=1,
        tags=["data-engineering", {spec.load_strategy!r}],
    ) as dag:
        load = PythonOperator(task_id="run_pipeline", python_callable=run_pipeline_task)
        reconcile = PythonOperator(task_id="reconcile", python_callable=run_reconciliation_task)
        load >> reconcile
    return dag


dag = build_dag()
'''
    return GeneratedFile(name="airflow_dag.py", content=code)


def _databricks_job(spec: PipelineSpec) -> GeneratedFile:
    slug = slugify(spec.pipeline_name)
    # Databricks uses Quartz cron (seconds first); expand a 5-field cron.
    fields = spec.schedule.split()
    quartz = f"0 {' '.join(fields)}" if len(fields) == 5 else spec.schedule
    job = {
        "name": slug,
        "description": f"{spec.source_system} -> {spec.destination_system} ({spec.load_strategy}); "
                       "generated by the AI Data Engineering Studio agent layer.",
        "tasks": [{
            "task_key": "run_pipeline",
            "spark_python_task": {"python_file": f"/Workspace/pipelines/{slug}/pipeline.py",
                                  "source": "WORKSPACE"},
            "job_cluster_key": "pipeline_cluster",
            "timeout_seconds": 14400,
            "max_retries": 3,
        }],
        "job_clusters": [{
            "job_cluster_key": "pipeline_cluster",
            "new_cluster": {
                "spark_version": "15.4.x-scala2.12",
                "node_type_id": "Standard_DS3_v2",
                "driver_node_type_id": "Standard_DS3_v2",
                "num_workers": 2,
                "data_security_mode": "SINGLE_USER",
                "runtime_engine": "PHOTON",
                "custom_tags": {"pipeline": slug, "load_strategy": spec.load_strategy},
                # Secret scope references only; values live in the scope.
                "spark_env_vars": {"SOURCE_DB_CREDENTIAL": "{{secrets/pipeline-scope/source-db-credential}}"},
            },
        }],
        "schedule": {"quartz_cron_expression": quartz, "timezone_id": "UTC",
                     "pause_status": "PAUSED"},
        "max_concurrent_runs": 1,
        "tags": {"pipeline": slug, "load_strategy": spec.load_strategy},
    }
    return GeneratedFile(name="databricks_job.json", content=json.dumps(job, indent=2) + "\n")


def _adf_pipeline(spec: PipelineSpec) -> GeneratedFile:
    slug = slugify(spec.pipeline_name)
    pipeline = {
        "name": slug,
        "properties": {
            "description": f"{spec.source_system} -> {spec.destination_system} ({spec.load_strategy}); "
                           "generated by the AI Data Engineering Studio agent layer. "
                           "Linked services must reference Azure Key Vault secrets, never literals.",
            "activities": [
                {
                    "name": "CopySourceToStaging",
                    "type": "Copy",
                    "dependsOn": [],
                    "policy": {"timeout": "04:00:00", "retry": 3, "retryIntervalInSeconds": 300},
                    "typeProperties": {
                        "source": {"type": "RelationalSource",
                                   "query": f"SELECT * FROM {spec.source_table}"},
                        "sink": {"type": "RelationalSink", "writeBehavior": "upsert",
                                 "upsertSettings": {"keys": list(spec.primary_keys)}},
                    },
                    "inputs": [{"referenceName": "SourceDataset", "type": "DatasetReference"}],
                    "outputs": [{"referenceName": "DestinationDataset", "type": "DatasetReference"}],
                },
                {
                    "name": "RunDataQualityAndReconciliation",
                    "type": "Script",
                    "dependsOn": [{"activity": "CopySourceToStaging",
                                   "dependencyConditions": ["Succeeded"]}],
                    "policy": {"timeout": "01:00:00", "retry": 2, "retryIntervalInSeconds": 120},
                    "typeProperties": {
                        "scripts": [{"type": "Query",
                                     "text": f"SELECT COUNT(*) AS destination_rows FROM {spec.destination_table}"}],
                        "scriptBlockExecutionTimeout": "02:00:00",
                    },
                    "linkedServiceName": {"referenceName": "DestinationLinkedService",
                                          "type": "LinkedServiceReference"},
                },
            ],
            "parameters": {
                "watermarkColumn": {"type": "String", "defaultValue": spec.watermark_column or ""},
                "loadStrategy": {"type": "String", "defaultValue": spec.load_strategy},
            },
            "annotations": ["generated", spec.load_strategy],
        },
    }
    return GeneratedFile(name="adf_pipeline.json", content=json.dumps(pipeline, indent=2) + "\n")


def _glue_workflow(spec: PipelineSpec) -> GeneratedFile:
    slug = slugify(spec.pipeline_name)
    code = f'''"""{spec.pipeline_name} AWS Glue workflow ({spec.load_strategy}: {spec.source_system} -> {spec.destination_system}).

Generated by the AI Data Engineering Studio agent layer. Running this module
creates/updates the Glue job + scheduled trigger via boto3; credentials come
from the ambient AWS role / Secrets Manager references, never literals.
"""

from __future__ import annotations

import logging
import os

try:
    import boto3
except ImportError:  # importable for review/tests without boto3
    boto3 = None  # type: ignore[assignment]

logger = logging.getLogger("{slug}")

CONFIG = {{
    "job_name": "{slug}",
    "workflow_name": "{slug}_workflow",
    "script_location": os.environ.get("GLUE_SCRIPT_LOCATION", "s3://REPLACE_ME/pipelines/{slug}/pipeline.py"),
    "role_arn_env": "GLUE_ROLE_ARN",  # environment reference, not a literal ARN with account id baked in
    "schedule": {spec.schedule!r},
    "source_system": {spec.source_system!r},
    "destination_system": {spec.destination_system!r},
    "load_strategy": {spec.load_strategy!r},
    "worker_type": "G.1X",
    "number_of_workers": 5,
    "max_retries": 3,
    "timeout_minutes": 240,
}}


def glue_client(region: str | None = None):
    """Build a Glue boto3 client; raises clearly when boto3 is absent."""
    if boto3 is None:
        raise RuntimeError("boto3 is not installed; install requirements.txt first.")
    return boto3.client("glue", region_name=region or os.environ.get("AWS_REGION", "us-east-1"))


def ensure_job(client, config: dict) -> str:
    """Create or update the Glue Spark job; returns the job name."""
    role_arn = os.environ.get(config["role_arn_env"])
    if not role_arn:
        raise RuntimeError(f"Set {{config['role_arn_env']}} to the Glue execution role ARN.")
    job = {{
        "Name": config["job_name"],
        "Role": role_arn,
        "Command": {{"Name": "glueetl", "ScriptLocation": config["script_location"], "PythonVersion": "3"}},
        "DefaultArguments": {{
            "--job-language": "python",
            "--enable-metrics": "",
            "--enable-continuous-cloudwatch-log": "true",
            "--source_system": config["source_system"],
            "--destination_system": config["destination_system"],
            "--load_strategy": config["load_strategy"],
        }},
        "MaxRetries": config["max_retries"],
        "Timeout": config["timeout_minutes"],
        "WorkerType": config["worker_type"],
        "NumberOfWorkers": config["number_of_workers"],
        "GlueVersion": "4.0",
    }}
    try:
        client.create_job(**job)
        logger.info("Created Glue job %s", config["job_name"])
    except client.exceptions.AlreadyExistsException:
        client.update_job(JobName=config["job_name"], JobUpdate={{k: v for k, v in job.items() if k != "Name"}})
        logger.info("Updated Glue job %s", config["job_name"])
    return config["job_name"]


def ensure_schedule(client, config: dict) -> str:
    """Create the scheduled trigger (Glue cron syntax mirrors the spec schedule)."""
    trigger_name = config["job_name"] + "_schedule"
    fields = config["schedule"].split()
    glue_cron = "cron(" + " ".join(fields) + " *)" if len(fields) == 5 else config["schedule"]
    try:
        client.create_trigger(
            Name=trigger_name, Type="SCHEDULED", Schedule=glue_cron,
            Actions=[{{"JobName": config["job_name"]}}], StartOnCreation=True)
        logger.info("Created Glue trigger %s (%s)", trigger_name, glue_cron)
    except client.exceptions.AlreadyExistsException:
        logger.info("Glue trigger %s already exists.", trigger_name)
    return trigger_name


def main() -> None:
    """Provision the Glue job + trigger from CONFIG."""
    logging.basicConfig(level=logging.INFO)
    client = glue_client()
    ensure_job(client, CONFIG)
    ensure_schedule(client, CONFIG)


if __name__ == "__main__":
    main()
'''
    return GeneratedFile(name="glue_workflow.py", content=code)


def _prefect_flow(spec: PipelineSpec) -> GeneratedFile:
    slug = slugify(spec.pipeline_name)
    code = f'''"""{spec.pipeline_name} Prefect flow ({spec.load_strategy}: {spec.source_system} -> {spec.destination_system}).

Generated by the AI Data Engineering Studio agent layer. Schedule: {spec.schedule}
(register a deployment with that cron; secrets via Prefect blocks / environment
references, never literals).
"""

from __future__ import annotations

import logging

try:
    from prefect import flow, task
except ImportError:  # importable for review/tests without Prefect installed
    def task(*_args, **_kwargs):  # type: ignore[no-redef]
        def decorator(fn):
            return fn
        return decorator

    def flow(*_args, **_kwargs):  # type: ignore[no-redef]
        def decorator(fn):
            return fn
        return decorator

logger = logging.getLogger("{slug}")


@task(retries=3, retry_delay_seconds=300, timeout_seconds=14400)
def run_pipeline_task() -> None:
    """Execute pipeline.py's entry point."""
    import pipeline  # deployed alongside this flow

    pipeline.main()


@task(retries=2, retry_delay_seconds=120)
def run_reconciliation_task() -> None:
    """Placeholder gate: wire to transformation.sql reconciliation output."""
    logger.info("Reconciliation gate for %s: verify staged vs destination counts.", "{slug}")


@flow(name="{slug}", log_prints=True)
def {slug}_flow() -> None:
    """Load, then reconcile. Schedule with cron {spec.schedule!r} at deployment."""
    run_pipeline_task()
    run_reconciliation_task()


if __name__ == "__main__":
    {slug}_flow()
'''
    return GeneratedFile(name="prefect_flow.py", content=code)


_ORCHESTRATION_BUILDERS = {
    "airflow": _airflow_dag,
    "databricks": _databricks_job,
    "adf": _adf_pipeline,
    "glue": _glue_workflow,
    "prefect": _prefect_flow,
}


def generate_orchestration_file(spec: PipelineSpec) -> GeneratedFile:
    """The orchestration artefact for ``spec.orchestrator`` (all five real)."""
    return _ORCHESTRATION_BUILDERS[spec.orchestrator](spec)


# --------------------------------------------------------------------------
# Supporting artefacts
# --------------------------------------------------------------------------

def _requirements(spec: PipelineSpec) -> str:
    lines = ["# Generated requirements — pin exact versions after review in your environment.",
             "pyspark>=3.5,<4.0", "pytest>=8.0"]
    dest = spec.destination_system.strip().lower()
    if dest in {"databricks", "delta", "lakehouse", "adls"}:
        lines.append("delta-spark>=3.2")
    if spec.source_system.strip().lower() in {"kafka", "kinesis", "event_hub", "eventhub"}:
        lines.append("# Kafka connector ships with your Spark distribution (spark-sql-kafka-0-10).")
    orchestrator_deps = {"airflow": "apache-airflow>=2.9", "prefect": "prefect>=3.0",
                         "glue": "boto3>=1.34"}
    if spec.orchestrator in orchestrator_deps:
        lines.append(orchestrator_deps[spec.orchestrator])
    return "\n".join(lines) + "\n"


def _config_example(spec: PipelineSpec) -> str:
    return f"""# {spec.pipeline_name} configuration example.
# Secret values are environment-variable REFERENCES (${{...}}), never literals.
pipeline:
  name: {slugify(spec.pipeline_name)}
  load_strategy: {spec.load_strategy}
  scd_type: {spec.scd_type}
  schedule: "{spec.schedule}"
  orchestrator: {spec.orchestrator}
source:
  system: {spec.source_system}
  table: {spec.source_table}
  jdbc_url: "${{SOURCE_JDBC_URL}}"
  user: "${{SOURCE_DB_USER}}"
  credential: "${{SOURCE_DB_CREDENTIAL}}"
destination:
  system: {spec.destination_system}
  table: {spec.destination_table}
  sql_dialect: {spec.sql_dialect}
incremental:
  watermark_column: {spec.watermark_column or "null"}
  watermark_state_path: {slugify(spec.pipeline_name)}_watermark.json
primary_keys: {json.dumps(spec.primary_keys)}
cdc:
  source_is_compacted_feed: {str(spec.source_is_compacted_feed).lower()}
  event_log_available: {str(spec.event_log_available).lower()}
  risk_signoff: "{spec.risk_signoff or ''}"  # or set CDC_RISK_SIGNOFF in the environment
"""


def _schema_mapping_json(spec: PipelineSpec) -> str:
    payload = {
        "pipeline_name": spec.pipeline_name,
        "source_system": spec.source_system,
        "destination_system": spec.destination_system,
        "source_table": spec.source_table,
        "destination_table": spec.destination_table,
        "primary_keys": list(spec.primary_keys),
        "mappings": [m.model_dump() for m in effective_mappings(spec)],
        "note": "Generated from the pipeline spec; verify against live source/destination schemas.",
    }
    return json.dumps(payload, indent=2) + "\n"


def _lineage_evidence(spec: PipelineSpec) -> str:
    mappings = effective_mappings(spec)
    rows = "\n".join(
        f"| `{spec.source_table}.{m.source_column}` | `{m.source_type}` | "
        f"`{m.transformation or 'CAST'}` | `{spec.destination_table}.{m.destination_column}` | "
        f"`{m.destination_type}` |"
        for m in mappings
    ) or "| _(no mappings in spec — synthetic example only)_ | | | | |"
    return f"""# Lineage Evidence — {spec.pipeline_name}

- **Source:** {spec.source_system} · `{spec.source_table}`
- **Destination:** {spec.destination_system} · `{spec.destination_table}`
- **Load strategy:** {spec.load_strategy} · **SCD Type:** {spec.scd_type} · **Orchestrator:** {spec.orchestrator}
{f"- **Industry context:** {spec.industry_context}" if spec.industry_context else ""}

## Column-level lineage (from spec mappings)

| Source column | Source type | Transformation | Destination column | Destination type |
|---|---|---|---|---|
{rows}

## Honest scope

This evidence is derived from the pipeline **specification** at generation
time. It is not observed runtime lineage: confirm it against the deployed
pipeline's actual reads/writes (e.g. Spark event logs, warehouse query
history, or an OpenLineage emitter) before using it as audit evidence.
"""


def _optimization_report(spec: PipelineSpec) -> str:
    # Rule-based suggestions + a clearly-labelled approximate cost model.
    suggestions = [
        "Partition/cluster the destination by the primary filter column "
        f"({spec.watermark_column or 'the main date/key column'}) so incremental reads prune files.",
        "Size output files to ~128 MB–1 GB (coalesce/repartition before write; enable auto-optimize/OPTIMIZE on Delta).",
        "Broadcast small dimension tables in joins; watch for shuffle-heavy joins on high-cardinality keys.",
        "Set `spark.sql.shuffle.partitions` from data volume (≈1 partition per 128 MB shuffled), not the default 200.",
        "Cache only reused DataFrames and unpersist them; avoid `collect()` on unbounded data.",
        "Predicate pushdown: keep watermark filters in the source query so the source does the pruning.",
    ]
    if spec.load_strategy == "streaming":
        suggestions.append("Streaming: size micro-batches via trigger interval, keep checkpoint storage durable, "
                           "and monitor input rows/sec vs processed rows/sec for backpressure.")
    if spec.load_strategy == "cdc":
        suggestions.append("CDC: deduplicate on (primary key, commit timestamp) before merge; "
                           "compact small change files frequently to keep merge scans cheap.")
    if spec.scd_type == 2:
        suggestions.append("SCD2: index/cluster on (business key, is_current) — current-row lookups dominate merge cost.")
    # Approximate cost: explicit, replaceable assumptions — NOT a quote.
    assumed_gb_per_run = 100.0
    assumed_runs_per_month = 30
    assumed_dbu_per_hour = 10.0
    assumed_hours_per_run = 0.5
    assumed_price_per_dbu = 0.30
    monthly = assumed_runs_per_month * assumed_hours_per_run * assumed_dbu_per_hour * assumed_price_per_dbu
    bullet_list = "\n".join(f"- {s}" for s in suggestions)
    return f"""# Optimization Report — {spec.pipeline_name}

Rule-based Spark tuning suggestions for {spec.source_system} -> {spec.destination_system}
({spec.load_strategy}, SCD Type {spec.scd_type}). Validate each against Spark UI
metrics from a real run; none of these were measured against your data.

## Suggestions

{bullet_list}

## Approximate cost (labelled estimate — assumptions, not a quote)

| Assumption | Value |
|---|---|
| Data volume per run | {assumed_gb_per_run:g} GB (assumed; replace with measured volume) |
| Runs per month | {assumed_runs_per_month} (assumed from a daily schedule) |
| Compute per run | {assumed_dbu_per_hour:g} DBU/hour × {assumed_hours_per_run:g} h (assumed) |
| Price | ${assumed_price_per_dbu:.2f} per DBU (assumed list-price placeholder) |
| **Estimated compute cost** | **≈ ${monthly:,.2f}/month** |

This estimate excludes storage, networking/egress, source-system costs and
orchestrator fees. Recompute with your cloud's current pricing and measured
runtime before using it for budgeting.
"""


def generate_test_code(spec: PipelineSpec) -> str:
    """pytest module covering pure helpers + package-level invariants."""
    return f'''"""Tests for {spec.pipeline_name} (generated; synthetic data only).

Pure-helper tests run without PySpark; Spark-dependent behaviour is covered
by the compile/config invariants here and should be extended with a local
SparkSession fixture using SYNTHETIC example rows before production use.
"""

from __future__ import annotations

import importlib.util
import os
import pathlib

import pytest

_HERE = pathlib.Path(__file__).parent
_spec = importlib.util.spec_from_file_location("pipeline_under_test", _HERE / "pipeline.py")
pipeline = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(pipeline)


def test_config_matches_spec() -> None:
    assert pipeline.CONFIG["source_system"] == {spec.source_system!r}
    assert pipeline.CONFIG["destination_system"] == {spec.destination_system!r}
    assert pipeline.CONFIG["load_strategy"] == {spec.load_strategy!r}
    assert pipeline.CONFIG["primary_keys"] == {list(spec.primary_keys)!r}


def test_no_credential_literals_in_config() -> None:
    # Secret references are environment-variable NAMES, never values.
    for reference in pipeline.CONFIG["secret_refs"].values():
        assert reference == reference.upper() and " " not in reference


def test_get_secret_reads_environment() -> None:
    assert pipeline.get_secret("EXAMPLE_REF", environ={{"EXAMPLE_REF": "synthetic-value"}}) == "synthetic-value"
    with pytest.raises(RuntimeError):
        pipeline.get_secret("MISSING_REF", environ={{}})


def test_reconcile_within_and_beyond_tolerance() -> None:
    logger = pipeline.get_logger("test")
    assert pipeline.reconcile(100, 100, 0, logger)["within_tolerance"] is True
    with pytest.raises(RuntimeError):
        pipeline.reconcile(100, 90, 0, logger)


def test_cdc_gate_blocks_compacted_feed_without_signoff(monkeypatch) -> None:
    logger = pipeline.get_logger("test")
    monkeypatch.delenv("CDC_RISK_SIGNOFF", raising=False)
    with pytest.raises(RuntimeError):
        pipeline.validate_cdc_control_totals(
            source_count=100, destination_count=100, source_is_compacted_feed=True,
            event_log_available=False, risk_signoff=None, tolerance=0, logger=logger)
    # With a recorded sign-off and matching totals the gate passes.
    assert pipeline.validate_cdc_control_totals(
        source_count=100, destination_count=100, source_is_compacted_feed=True,
        event_log_available=False, risk_signoff="synthetic test sign-off",
        tolerance=0, logger=logger) is True


def test_with_retries_recovers() -> None:
    logger = pipeline.get_logger("test")
    attempts = {{"count": 0}}

    def flaky() -> str:
        attempts["count"] += 1
        if attempts["count"] < 3:
            raise ValueError("synthetic transient failure")
        return "ok"

    assert pipeline.with_retries(flaky, attempts=3, base_delay_seconds=0.0, logger=logger) == "ok"


def test_generated_python_compiles() -> None:
    for path in _HERE.glob("*.py"):
        compile(path.read_text(encoding="utf-8"), str(path), "exec")
'''


def _readme(spec: PipelineSpec, file_names: list[str]) -> str:
    files = "\n".join(f"- `{name}`" for name in file_names)
    return f"""# {spec.pipeline_name}

{spec.source_system} (`{spec.source_table}`) -> {spec.destination_system}
(`{spec.destination_table}`) · {spec.load_strategy} load · SCD Type {spec.scd_type}
· orchestrator: {spec.orchestrator} · schedule: `{spec.schedule}`
{f"· industry context: {spec.industry_context}" if spec.industry_context else ""}

## Files

{files}

## Run

1. Install dependencies: `pip install -r requirements.txt`
2. Inject secret references as environment variables (see `config.example.yaml`);
   never commit credential values.
3. Review `pipeline.py` + `transformation.sql`, then run the tests:
   `pytest test_pipeline.py`
4. Deploy the orchestration artefact for **{spec.orchestrator}** and enable its schedule.

## Honest scope

Generated by deterministic, rule-based templates in the AI Data Engineering
Studio agent layer — not by a live connection to your systems. Before
production use, an engineer must verify: the real source/destination schemas
(any example columns are labelled synthetic), secret references, table/path
names, merge keys, DQ thresholds, and the reconciliation tolerance. Cost
figures in `optimization-report.md` are labelled estimates with stated
assumptions, and `lineage-evidence.md` reflects the spec, not observed
runtime lineage.
"""


def _secure_workspace_checklist(spec: PipelineSpec) -> str:
    return f"""# Secure Workspace Checklist — {spec.pipeline_name}

Destination is Azure/Databricks ({spec.destination_system}); apply this
deny-by-default checklist before the first production run. Items are
**proposed controls to verify in your workspace**, not claims about its
current state.

- [ ] Workspace network access: private endpoints / VNet injection; public
      network access disabled where supported; serverless egress restricted
      with an allow-list (deny-by-default) for PHI/PII workloads.
- [ ] Unity Catalog: catalogs/schemas per environment, least-privilege grants,
      no `ALL PRIVILEGES` for pipeline service principals.
- [ ] Secrets only via secret scopes backed by Azure Key Vault; rotate on a
      schedule; no credentials in notebooks, jobs, or git.
- [ ] Compute: single-user / service-principal job clusters, no shared
      interactive clusters for production data; Photon + current LTS runtime.
- [ ] Storage: ADLS Gen2 with hierarchical namespace, private endpoints,
      customer-managed keys if required, lifecycle rules for staging/quarantine.
- [ ] Audit: workspace audit logs + Unity Catalog lineage shipped to your SIEM;
      alert on permission changes and secret-scope access.
- [ ] Data protection: column masks / row filters for sensitive columns,
      quarantine tables access-restricted like production tables.
- [ ] CI/CD: deploy via Databricks Asset Bundles / ADF ARM from git with
      reviewed pull requests; jobs paused until sign-off.
"""


def generate_deployment_instructions(spec: PipelineSpec) -> str:
    """Step-by-step deployment instructions for the chosen orchestrator."""
    orchestration = generate_orchestration_file(spec).name
    steps = {
        "airflow": "Copy `airflow_dag.py` + `pipeline.py` to the DAGs folder (or a git-synced repo), "
                   "create Airflow connections/variables for the secret references, then unpause the DAG.",
        "databricks": "Upload `pipeline.py` to the workspace path in `databricks_job.json`, create the "
                      "`pipeline-scope` secret scope, import the job JSON (Jobs API / Asset Bundles), "
                      "run once manually, then set the schedule pause_status to UNPAUSED.",
        "adf": "Create linked services/datasets referenced by `adf_pipeline.json` (secrets via Azure Key "
               "Vault), import the pipeline JSON, validate, debug-run, then add a schedule trigger.",
        "glue": "Upload `pipeline.py` to the S3 script location, set GLUE_SCRIPT_LOCATION and GLUE_ROLE_ARN, "
                "run `glue_workflow.py` to provision the job + trigger, then start a test run.",
        "prefect": "Deploy `prefect_flow.py` with `prefect deploy` using the cron schedule, configure the work "
                   "pool and secret blocks, then enable the deployment schedule.",
    }[spec.orchestrator]
    return f"""# Deployment Instructions — {spec.pipeline_name}

Orchestrator: **{spec.orchestrator}** · Artefact: `{orchestration}` · Schedule: `{spec.schedule}`

1. Review the whole package (`README.md` honest-scope notes first) and run
   `pytest test_pipeline.py`.
2. Provision secret references (environment variables / secret scope / Key
   Vault) named in `config.example.yaml`; never commit credential values.
3. Create the destination table from `transformation.sql` in a dev environment
   and run one manual load; check DQ + reconciliation output.
4. {steps}
5. Monitor the first scheduled runs: row counts, DQ results, quarantine volume,
   watermark progression{", CDC control totals" if spec.load_strategy == "cdc" else ""}.
6. Rollback: pause the schedule, restore the destination from the pre-load
   snapshot/backup, and keep the staging/quarantine tables for diagnosis.
"""


def _is_azure_or_databricks(spec: PipelineSpec) -> bool:
    haystack = f"{spec.destination_system} {spec.sql_dialect} {spec.orchestrator}".lower()
    return any(token in haystack for token in ("azure", "databricks", "adls", "synapse", "adf"))


def generate_package(spec: PipelineSpec) -> GenerationResult:
    """Generate the full pipeline package for ``spec`` and validate it."""
    orchestration = generate_orchestration_file(spec)
    files = [
        GeneratedFile(name="pipeline.py", content=generate_pipeline_code(spec)),
        GeneratedFile(name="transformation.sql", content=generate_sql(spec)),
        orchestration,
        GeneratedFile(name="requirements.txt", content=_requirements(spec)),
        GeneratedFile(name="config.example.yaml", content=_config_example(spec)),
        GeneratedFile(name="schema_mapping.json", content=_schema_mapping_json(spec)),
        GeneratedFile(name="lineage-evidence.md", content=_lineage_evidence(spec)),
        GeneratedFile(name="optimization-report.md", content=_optimization_report(spec)),
        GeneratedFile(name="test_pipeline.py", content=generate_test_code(spec)),
    ]
    if _is_azure_or_databricks(spec):
        files.append(GeneratedFile(name="secure-workspace-checklist.md",
                                   content=_secure_workspace_checklist(spec)))
    files.append(GeneratedFile(name="README.md",
                               content=_readme(spec, [f.name for f in files] + ["README.md"])))
    validation = spec_issues(spec) + validate_package(files)
    return GenerationResult(files=files, validation=validation)
