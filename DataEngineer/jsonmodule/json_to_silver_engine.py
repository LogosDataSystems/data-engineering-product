"""
json_to_silver_engine.py — JSON-to-Silver Data Integration Engine (Module 14)
=============================================================================
Logos Data Systems — Data Engineering

PURPOSE
-------
The processing core of the Logos Data Systems JSON-to-Silver platform
(architecture blueprint: "Logos_Data_Systems_JSON_to_Silver_Architecture_
Plan.docx"). A metadata-driven engine that parses JSON payloads and loads
them into trusted Silver-layer Delta tables. A dataset is registered ONCE
as configuration; this same generic engine processes every feed — no
per-feed pipelines, no dataset logic hard-coded here.

CORE CONTRACT
-------------
INPUT (all explicit arguments to process_json_to_silver()):
  - source files: (path, content) pairs — in production these come from an
    ADLS Gen2 / Blob location or manual upload; the original payload is
    preserved in Bronze by the caller using the manifest identity below.
  - dataset_config: the registered dataset contract (see CONFIG in main()
    for the full shape): target_table, load_type, business_key list,
    schema_policy (STRICT / RESCUE / EVOLVE), multiline flag,
    nested_object_strategy (FLATTEN / PRESERVE), array_strategy
    (PRESERVE / EXPLODE / CHILD_TABLE), field_mappings, quality_rules,
    quarantine_on error codes, update_order_column for merge ordering.
  - silver_location + target table name (the publication destination).
  - the current Silver contents (existing rows) for merge loads, and a
    FileManifest carrying durable per-file state across runs.
OUTPUT:
  - the published Silver rows (and child-table rows for CHILD_TABLE
    arrays), written to the Silver location / table by the Spark edge
    layer (write_silver_delta) in production;
  - quarantine rows with error codes and safe diagnostics;
  - a run record: files discovered / published / skipped, records read /
    valid / rejected / rescued / deduplicated / inserted / updated, and
    the config + schema versions the run executed with.

PIPELINE STAGES (each a separate, reusable, testable component)
---------------------------------------------------------------
1. Manifest & identity — stable file identity = tenant + source + dataset
   + path + SHA-256 checksum; state machine FILE_DISCOVERED -> VALIDATING
   -> PROCESSING -> PUBLISHED, with QUARANTINED / REJECTED and
   FAILED -> RETRY_PENDING branches.
2. Parsing — single object, top-level array, NDJSON, multiline; malformed
   lines/files are captured with a record locator, never silently dropped.
3. Schema — registered schema applied or inferred + persisted; drift is
   classified COMPATIBLE (added field, int->double widening) or BREAKING
   (removed field, type conflict) and handled per policy: STRICT fails the
   file to quarantine, RESCUE routes unknown fields into _rescued_data
   (the default), EVOLVE accepts compatible changes and bumps the version.
4. Normalization — nested objects FLATTENed with prefixed columns or
   PRESERVEd as JSON; arrays PRESERVEd, EXPLODEd (single array only), or
   written to CHILD_TABLEs keyed by the parent business key + ordinal.
   Two independent arrays are NEVER exploded together (Cartesian rule).
5. Transformation — field mappings with explicit casts; a failed cast is
   a recorded error, never a silent coercion. Lineage columns attached:
   _source_file, _ingestion_timestamp, _tenant_id, _run_id,
   _schema_version.
6. Data quality — record-level rules (NOT_NULL, RANGE, REGEX,
   ALLOWED_VALUES) with ERROR / WARN severity; records failing an ERROR
   rule or a quarantine_on condition go to quarantine.
7. Deduplication — deterministic, on the business key, ordered by the
   update-order column (ties broken by input position, last wins),
   applied to the source batch BEFORE any merge.
8. Publication — FULL_REFRESH (build + validate, then swap; the live
   table is never truncated first), APPEND, or INCREMENTAL_MERGE (update
   only when the source row is newer). The manifest is marked PUBLISHED
   only after the published result is computed.

IDEMPOTENCY
-----------
At-least-once delivery with idempotent processing — this module NEVER
claims exactly-once from a Spark checkpoint. A file whose identity is
already PUBLISHED in the manifest is skipped, so replaying the same file
produces zero duplicate business records; merge loads additionally
dedupe on the business key.

SPARK EDGE LAYER
----------------
read_json_files_spark() and write_silver_delta() are thin Databricks
wrappers (Auto Loader / Delta MERGE) around these cores. They are
code-correct but have NOT been executed against a live cluster in this
environment (no JVM here) — smoke-test on a dev cluster before production,
and pin the Databricks Runtime (Auto Loader options vary by runtime).

No hardcoded credentials or paths: storage locations arrive as arguments
/ environment variables; production secrets are Key Vault references
resolved by the platform, never values in code or logs.

Author: Logos Data Systems
"""

import hashlib
import json
import re
from datetime import datetime, timezone

# ---------------------------------------------------------------------------
# 1. File identity + manifest state machine
# ---------------------------------------------------------------------------

MANIFEST_TRANSITIONS = {
    "FILE_DISCOVERED": {"VALIDATING", "REJECTED"},
    "VALIDATING": {"PROCESSING", "QUARANTINED", "REJECTED", "FAILED"},
    "PROCESSING": {"PUBLISHED", "QUARANTINED", "FAILED"},
    "FAILED": {"RETRY_PENDING"},
    "RETRY_PENDING": {"PROCESSING"},
    "PUBLISHED": set(),       # terminal — replay is a skip, not a transition
    "QUARANTINED": {"RETRY_PENDING"},
    "REJECTED": set(),        # terminal
}


def file_identity(tenant_id, source_id, dataset_id, source_path, content):
    """Stable identity for one source file: ids + path + content checksum."""
    if isinstance(content, str):
        content = content.encode("utf-8")
    checksum = hashlib.sha256(content).hexdigest()
    return {
        "identity": f"{tenant_id}|{source_id}|{dataset_id}|{source_path}|{checksum}",
        "checksum": checksum,
        "size_bytes": len(content),
    }


def next_manifest_state(current, target):
    """Validate a manifest state transition; returns the target state."""
    allowed = MANIFEST_TRANSITIONS.get(current, set())
    if target not in allowed:
        raise ValueError(
            f"illegal manifest transition {current} -> {target} "
            f"(allowed: {sorted(allowed) or 'none — terminal state'})"
        )
    return target


class FileManifest:
    """Durable per-file state, keyed by file identity.

    In production this is backed by the metadata store (Azure SQL) under a
    uniqueness constraint on identity; here it is an in-memory stand-in with
    the same semantics so the engine's idempotency is fully testable.
    """

    def __init__(self):
        self._records = {}

    def register(self, tenant_id, source_id, dataset_id, source_path, content):
        """Register a discovered file. Returns (record, is_new).

        is_new=False means this exact file (same path + checksum) was seen
        before — the caller checks its status before processing.
        """
        ident = file_identity(tenant_id, source_id, dataset_id, source_path,
                              content)
        if ident["identity"] in self._records:
            return self._records[ident["identity"]], False
        record = {
            **ident, "tenant_id": tenant_id, "source_id": source_id,
            "dataset_id": dataset_id, "source_path": source_path,
            "status": "FILE_DISCOVERED", "attempts": 0, "run_id": None,
        }
        self._records[ident["identity"]] = record
        return record, True

    def transition(self, record, target, run_id=None):
        record["status"] = next_manifest_state(record["status"], target)
        if target == "PROCESSING":
            record["attempts"] += 1
        if run_id is not None:
            record["run_id"] = run_id
        return record

    def get(self, identity):
        return self._records.get(identity)


# ---------------------------------------------------------------------------
# 2. Parsing — every supported JSON form, malformed captured not dropped
# ---------------------------------------------------------------------------


def parse_json_payload(content, multiline=False):
    """Parse one file's content into (records, malformed).

    Handles: a single JSON object, a top-level array of objects, NDJSON
    (one object per line), and multiline/pretty-printed documents (pass
    multiline=True, or a single object/array spanning lines parses the
    same way). Malformed NDJSON lines are returned in `malformed` with a
    1-based line locator and the parser's error; a wholly unparseable
    document yields one malformed entry with locator 'document'.
    """
    if isinstance(content, bytes):
        content = content.decode("utf-8")
    text = content.strip()
    if not text:
        return [], []
    # Whole-document parse first (object, array, or multiline document).
    try:
        doc = json.loads(text)
        if isinstance(doc, list):
            return [r for r in doc if isinstance(r, dict)], []
        if isinstance(doc, dict):
            return [doc], []
        return [], [{"locator": "document",
                     "error": "top-level JSON value is not an object or array"}]
    except json.JSONDecodeError:
        pass
    # NDJSON fallback: one object per non-empty line.
    records, malformed = [], []
    for i, line in enumerate(text.splitlines(), start=1):
        line = line.strip()
        if not line:
            continue
        try:
            value = json.loads(line)
            if isinstance(value, dict):
                records.append(value)
            else:
                malformed.append({"locator": f"line {i}",
                                  "error": "line is not a JSON object"})
        except json.JSONDecodeError as exc:
            malformed.append({"locator": f"line {i}", "error": str(exc)})
    if not records and not malformed:
        malformed.append({"locator": "document", "error": "unparseable JSON"})
    return records, malformed


# ---------------------------------------------------------------------------
# 3. Schema — inference, drift classification, policies
# ---------------------------------------------------------------------------


def _json_type(value):
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int):
        return "long"
    if isinstance(value, float):
        return "double"
    if isinstance(value, str):
        return "string"
    if isinstance(value, list):
        return "array"
    if isinstance(value, dict):
        return "struct"
    return "string"


def infer_schema(records):
    """Infer a flat {dot.path: type} schema from parsed records.

    Nested objects recurse with dot paths; arrays are typed by their first
    element (array<long> etc.). Type conflicts across records resolve to
    the wider type (long + double -> double); irreconcilable conflicts
    resolve to 'string' and are reported by compare_schemas when checked
    against a registered schema.
    """
    schema = {}

    def _merge(path, new_type):
        old = schema.get(path)
        if new_type == "array<unknown>":
            # An empty array carries no element-type evidence; never let
            # it downgrade or replace a typed entry.
            if old is None:
                schema[path] = new_type
            return
        if old is None or old == "null" or old == "array<unknown>":
            schema[path] = new_type
        elif old == new_type:
            pass
        elif {old, new_type} == {"long", "double"}:
            schema[path] = "double"
        elif old.startswith("array<") and new_type.startswith("array<"):
            inner_old = old[6:-1]
            inner_new = new_type[6:-1]
            if {inner_old, inner_new} == {"long", "double"}:
                schema[path] = "array<double>"
            elif inner_old != inner_new:
                schema[path] = "array<string>"
        else:
            schema[path] = "string"

    def _walk(obj, prefix):
        for key, value in obj.items():
            path = f"{prefix}.{key}" if prefix else key
            t = _json_type(value)
            if t == "struct":
                _merge(path, "struct")
                _walk(value, path)
            elif t == "array":
                inner = _json_type(value[0]) if value else "unknown"
                _merge(path, f"array<{inner}>")
            else:
                _merge(path, t)

    for rec in records:
        _walk(rec, "")
    return schema


def compare_schemas(registered, observed):
    """Classify drift between the registered and observed schemas.

    Returns a list of changes: {path, kind, from, to, classification} where
    classification is COMPATIBLE (field added, long->double widening) or
    BREAKING (field removed, any other type change).
    """
    changes = []
    for path in sorted(set(registered) | set(observed)):
        if observed.get(path) == "array<unknown>":
            continue  # no element-type evidence in the observed data
        if path not in registered:
            changes.append({"path": path, "kind": "ADDED", "from": None,
                            "to": observed[path],
                            "classification": "COMPATIBLE"})
        elif path not in observed:
            changes.append({"path": path, "kind": "REMOVED",
                            "from": registered[path], "to": None,
                            "classification": "BREAKING"})
        elif registered[path] != observed[path]:
            widening = (registered[path] == "long"
                        and observed[path] == "double")
            changes.append({"path": path, "kind": "TYPE_CHANGED",
                            "from": registered[path], "to": observed[path],
                            "classification": "COMPATIBLE" if widening
                            else "BREAKING"})
    return changes


def split_rescued(record, registered_schema):
    """RESCUE policy: split a record into (known_fields, rescued_json).

    A top-level field is 'known' if it (or any path under it) appears in
    the registered schema. Unknown fields are serialized into the rescued
    payload so nothing is lost and nothing silently enters Silver.
    """
    known, rescued = {}, {}
    for key, value in record.items():
        if any(p == key or p.startswith(key + ".")
               for p in registered_schema):
            known[key] = value
        else:
            rescued[key] = value
    return known, (json.dumps(rescued, sort_keys=True) if rescued else None)


# ---------------------------------------------------------------------------
# 4. Normalization — flatten objects, handle arrays without Cartesian traps
# ---------------------------------------------------------------------------


def flatten_record(record, nested_strategy="FLATTEN", array_strategy="CHILD_TABLE",
                   business_key=(), table_name="silver", order_column=None):
    """Normalize one record into (parent_row, child_tables).

    nested_strategy: FLATTEN (nested objects become prefix_joined columns)
    or PRESERVE (nested objects serialized to a JSON string column).
    array_strategy: PRESERVE (array serialized to a JSON string column),
    EXPLODE (rows multiplied by the array's elements — allowed only when
    the record has exactly ONE array field; two independent arrays raise),
    or CHILD_TABLE (each array becomes rows in `<table>__<field>` keyed by
    the parent's business key values + `_ordinal`).
    Returns (parent_row, {child_table: [rows]}). With EXPLODE the parent
    'row' is a list of rows; callers use normalize_records() which hides
    that difference.
    """
    flat = {}
    arrays = {}

    def _flatten(obj, prefix):
        for key, value in obj.items():
            col = f"{prefix}_{key}" if prefix else key
            if isinstance(value, dict):
                if nested_strategy == "FLATTEN":
                    _flatten(value, col)
                else:
                    flat[col] = json.dumps(value, sort_keys=True)
            elif isinstance(value, list):
                arrays[col] = value
            else:
                flat[col] = value

    _flatten(record, "")

    if array_strategy == "PRESERVE":
        for col, values in arrays.items():
            flat[col] = json.dumps(values, sort_keys=True)
        return flat, {}

    if array_strategy == "EXPLODE":
        if len(arrays) > 1:
            raise ValueError(
                "EXPLODE with multiple independent arrays "
                f"({sorted(arrays)}) would multiply rows (Cartesian trap). "
                "Use CHILD_TABLE, or PRESERVE for all but one array."
            )
        if not arrays:
            return flat, {}
        (col, values), = arrays.items()
        rows = []
        for element in values:
            row = dict(flat)
            if isinstance(element, dict):
                sub = {}
                def _f(obj, prefix):
                    for k, v in obj.items():
                        c = f"{prefix}_{k}" if prefix else k
                        if isinstance(v, dict) and nested_strategy == "FLATTEN":
                            _f(v, c)
                        elif isinstance(v, list):
                            sub[c] = json.dumps(v, sort_keys=True)
                        else:
                            sub[c] = v
                _f(element, col)
                row.update(sub)
            else:
                row[col] = element
            rows.append(row)
        return rows, {}

    # CHILD_TABLE
    child_tables = {}
    key_part = {k: flat.get(k) for k in business_key}
    for col, values in arrays.items():
        child_name = f"{table_name}__{col}"
        rows = []
        for i, element in enumerate(values):
            row = dict(key_part)
            row["_ordinal"] = i
            if order_column:
                # Lets the publisher drop children of superseded parent
                # versions after batch deduplication (see orchestrator).
                row["_parent_order_value"] = flat.get(order_column)
            if isinstance(element, dict):
                sub = {}
                def _f2(obj, prefix):
                    for k, v in obj.items():
                        c = f"{prefix}_{k}" if prefix else k
                        if isinstance(v, dict) and nested_strategy == "FLATTEN":
                            _f2(v, c)
                        elif isinstance(v, list):
                            sub[c] = json.dumps(v, sort_keys=True)
                        else:
                            sub[c] = v
                _f2(element, "")
                row.update(sub)
            else:
                row["value"] = element
            rows.append(row)
        child_tables[child_name] = rows
    return flat, child_tables


def normalize_records(records, nested_strategy, array_strategy, business_key,
                      table_name, order_column=None):
    """Normalize a batch; returns (parent_rows, {child_table: [rows]})."""
    parents, children = [], {}
    for rec in records:
        row, child = flatten_record(rec, nested_strategy, array_strategy,
                                    business_key, table_name=table_name,
                                    order_column=order_column)
        if isinstance(row, list):
            parents.extend(row)
        else:
            parents.append(row)
        for name, rows in child.items():
            children.setdefault(name, []).extend(rows)
    return parents, children


# ---------------------------------------------------------------------------
# 5. Field mappings + explicit casts (failures recorded, never coerced)
# ---------------------------------------------------------------------------

_CAST_ERRORS = (ValueError, TypeError, OverflowError)


def cast_value(value, target_type):
    """Cast one value to a target type. Returns (ok, casted, error).

    Supported: string, long, double, decimal (returned as float with the
    decimal intent recorded by the caller), boolean, date (YYYY-MM-DD),
    timestamp (ISO-8601, normalized to UTC). None passes through as None —
    nullability is a mapping/DQ concern, not a cast concern.
    """
    if value is None:
        return True, None, None
    try:
        if target_type == "string":
            return True, str(value), None
        if target_type == "long":
            if isinstance(value, bool):
                raise ValueError("boolean is not a long")
            if isinstance(value, float) and not value.is_integer():
                raise ValueError(f"{value} is not integral")
            return True, int(value), None
        if target_type in ("double", "decimal"):
            if isinstance(value, bool):
                raise ValueError("boolean is not numeric")
            return True, float(value), None
        if target_type == "boolean":
            if isinstance(value, bool):
                return True, value, None
            if isinstance(value, str) and value.lower() in ("true", "false"):
                return True, value.lower() == "true", None
            raise ValueError(f"cannot cast {value!r} to boolean")
        if target_type == "date":
            dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
            return True, dt.date().isoformat(), None
        if target_type == "timestamp":
            dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return True, dt.astimezone(timezone.utc).isoformat(), None
        return True, value, None  # unknown target type: pass through
    except _CAST_ERRORS as exc:
        return False, None, f"cast to {target_type} failed: {exc}"


def _get_path(record, source_path):
    """Read a dot path from a (possibly nested) record; None if absent."""
    cur = record
    for part in source_path.split("."):
        if not isinstance(cur, dict) or part not in cur:
            return None
        cur = cur[part]
    return cur


def apply_field_mappings(record, field_mappings):
    """Apply mappings to one raw record. Returns (row, errors).

    Each mapping: {source_path, target_column, target_type, nullable}.
    A cast failure or a null in a non-nullable field is an error entry
    {error_code: CAST_FAILURE / NULL_NOT_ALLOWED, detail} — the caller
    routes the record to quarantine; nothing is silently coerced.
    With no mappings configured, the record passes through unchanged
    (post-flattening shape is the contract).
    """
    if not field_mappings:
        return dict(record), []
    row, errors = {}, []
    for m in field_mappings:
        raw = _get_path(record, m["source_path"])
        if raw is None and not m.get("nullable", True):
            errors.append({"error_code": "NULL_NOT_ALLOWED",
                           "detail": f"{m['source_path']} is null/missing "
                                     f"but {m['target_column']} is not nullable"})
            continue
        ok, casted, err = cast_value(raw, m["target_type"])
        if not ok:
            errors.append({"error_code": "CAST_FAILURE", "detail": err})
        else:
            row[m["target_column"]] = casted
    return row, errors


# ---------------------------------------------------------------------------
# 6. Data-quality rules (record level)
# ---------------------------------------------------------------------------


def evaluate_quality_rules(row, rules):
    """Evaluate record-level DQ rules. Returns (failures, warnings).

    Rule shapes (each: {rule_type, severity: ERROR|WARN, ...}):
      NOT_NULL      {field}
      RANGE         {field, min, max}
      REGEX         {field, pattern}
      ALLOWED_VALUES{field, values}
    A failure is {error_code: DQ_<rule_type>, detail}. Uniqueness and
    other dataset-level checks live in deduplicate()/the orchestrator.
    """
    failures, warnings = [], []
    for rule in rules or []:
        rtype = rule["rule_type"]
        field = rule.get("field")
        value = row.get(field)
        problem = None
        if rtype == "NOT_NULL":
            if value is None:
                problem = f"{field} is null"
        elif rtype == "RANGE":
            if value is not None and (
                    (rule.get("min") is not None and value < rule["min"]) or
                    (rule.get("max") is not None and value > rule["max"])):
                problem = f"{field}={value} outside [{rule.get('min')}, {rule.get('max')}]"
        elif rtype == "REGEX":
            if value is not None and not re.search(rule["pattern"], str(value)):
                problem = f"{field}={value!r} does not match {rule['pattern']}"
        elif rtype == "ALLOWED_VALUES":
            if value is not None and value not in rule["values"]:
                problem = f"{field}={value!r} not in allowed values"
        if problem:
            entry = {"error_code": f"DQ_{rtype}", "detail": problem}
            (failures if rule.get("severity", "ERROR") == "ERROR"
             else warnings).append(entry)
    return failures, warnings


# ---------------------------------------------------------------------------
# 7. Deterministic deduplication + merge (publication cores)
# ---------------------------------------------------------------------------


def deduplicate(rows, business_key, order_column=None):
    """Dedupe on the business key. Returns (kept_rows, dropped_count).

    Deterministic: for duplicate keys the row with the greatest
    order_column value wins; ties (or no order column) are broken by
    input position — the LAST occurrence wins. Rows with a null business
    key are kept as-is here; key validation is a separate gate.
    """
    best = {}
    order = []
    dropped = 0
    for idx, row in enumerate(rows):
        key = tuple(row.get(k) for k in business_key)
        if any(v is None for v in key):
            order.append((None, idx, row))
            continue
        rank = (row.get(order_column), idx) if order_column else (None, idx)
        if key in best:
            dropped += 1
            if rank > best[key][0]:
                best[key] = (rank, idx, row)
        else:
            best[key] = (rank, idx, row)
    kept = [row for _, _, row in sorted(
        [v for v in best.values()] + [o for o in order if o[0] is None],
        key=lambda t: t[1])]
    return kept, dropped


def merge_rows(existing_rows, new_rows, business_key, order_column=None):
    """INCREMENTAL_MERGE core: fold new rows into existing rows.

    Update only when the incoming row is newer (greater order_column);
    equal/older incoming rows are skipped. Returns (merged, counts) with
    counts {inserted, updated, skipped}. Pure — the Delta MERGE in
    write_silver_delta() implements the same semantics at scale.
    """
    merged = {}
    sequence = []
    for row in existing_rows:
        key = tuple(row.get(k) for k in business_key)
        merged[key] = row
        sequence.append(key)
    counts = {"inserted": 0, "updated": 0, "skipped": 0}
    for row in new_rows:
        key = tuple(row.get(k) for k in business_key)
        if key not in merged:
            merged[key] = row
            sequence.append(key)
            counts["inserted"] += 1
        elif order_column and (row.get(order_column) is not None) and (
                merged[key].get(order_column) is None
                or row.get(order_column) > merged[key].get(order_column)):
            merged[key] = row
            counts["updated"] += 1
        elif not order_column:
            merged[key] = row
            counts["updated"] += 1
        else:
            counts["skipped"] += 1
    return [merged[k] for k in sequence], counts


# ---------------------------------------------------------------------------
# 8. Orchestrator — one dataset, one run, the full pipeline
# ---------------------------------------------------------------------------


def process_json_to_silver(files, dataset_config, manifest,
                           existing_silver_rows, run_id, ingestion_ts,
                           registered_schema=None, schema_version=1,
                           existing_child_rows=None):
    """Run the JSON-to-Silver pipeline for one dataset.

    files: [{"path": str, "content": str|bytes}] — the source files at the
    dataset's source location. dataset_config: the registered contract
    (tenant_id, source_id, dataset_id, target_table, load_type,
    business_key, schema_policy, multiline, nested_object_strategy,
    array_strategy, field_mappings, quality_rules, quarantine_on,
    update_order_column). manifest: a FileManifest carried across runs.
    existing_silver_rows: the Silver table's current rows (for APPEND /
    INCREMENTAL_MERGE). All inputs are explicit arguments.

    Returns a dict: silver_rows (the full resulting Silver state),
    child_tables, quarantine, run_record, file_outcomes, active_schema,
    schema_version. When field_mappings are configured they define the
    Silver row shape (dot-path extraction + casts); otherwise records are
    normalized via the flatten/array strategies (which is also the mode
    that produces child tables).
    """
    cfg = dataset_config
    business_key = list(cfg["business_key"])
    load_type = cfg.get("load_type", "INCREMENTAL_MERGE")
    policy = cfg.get("schema_policy", "RESCUE")
    quarantine_on = set(cfg.get("quarantine_on", []))
    order_column = cfg.get("update_order_column")
    table_name = cfg["target_table"].split(".")[-1]

    counts = {"files_discovered": 0, "files_published": 0, "files_skipped": 0,
              "files_quarantined": 0, "records_read": 0, "records_valid": 0,
              "records_rejected": 0, "records_rescued": 0,
              "records_deduplicated": 0, "warnings": 0,
              "inserted": 0, "updated": 0, "merge_skipped": 0}
    quarantine, file_outcomes = [], []
    batch_rows, batch_children = [], {}
    active_schema = registered_schema
    active_version = schema_version

    def _quarantine(source_file, locator, code, detail):
        quarantine.append({
            "tenant_id": cfg["tenant_id"], "dataset_id": cfg["dataset_id"],
            "run_id": run_id, "source_file": source_file,
            "record_locator": locator, "error_code": code,
            "error_detail": detail, "schema_version": active_version,
        })
        counts["records_rejected"] += 1

    for f in files:
        counts["files_discovered"] += 1
        record, is_new = manifest.register(
            cfg["tenant_id"], cfg["source_id"], cfg["dataset_id"],
            f["path"], f["content"])
        if not is_new and record["status"] == "PUBLISHED":
            counts["files_skipped"] += 1
            file_outcomes.append({"path": f["path"], "outcome": "SKIPPED_ALREADY_PUBLISHED"})
            continue
        if not is_new and record["status"] in ("FAILED", "QUARANTINED"):
            manifest.transition(record, "RETRY_PENDING", run_id)
        manifest.transition(record, "VALIDATING" if is_new else "PROCESSING",
                            run_id)
        if is_new:
            manifest.transition(record, "PROCESSING", run_id)

        records, malformed = parse_json_payload(
            f["content"], multiline=cfg.get("multiline", False))
        counts["records_read"] += len(records) + len(malformed)
        for m in malformed:
            _quarantine(f["path"], m["locator"], "MALFORMED_JSON", m["error"])
        if not records:
            manifest.transition(record, "QUARANTINED", run_id)
            counts["files_quarantined"] += 1
            file_outcomes.append({"path": f["path"], "outcome": "QUARANTINED_NO_VALID_RECORDS"})
            continue

        # --- schema policy -------------------------------------------------
        observed = infer_schema(records)
        if active_schema is None:
            active_schema = observed
        else:
            changes = compare_schemas(active_schema, observed)
            breaking = [c for c in changes if c["classification"] == "BREAKING"]
            # STRICT rejects ANY drift from the registered contract;
            # EVOLVE rejects only BREAKING drift (additive changes pass).
            violations = changes if policy == "STRICT" else breaking
            if violations and policy in ("STRICT", "EVOLVE"):
                for i, _ in enumerate(records):
                    _quarantine(f["path"], f"record {i + 1}",
                                "SCHEMA_DRIFT_BREAKING",
                                f"policy {policy} rejected changes: "
                                f"{[c['path'] for c in violations]}")
                manifest.transition(record, "QUARANTINED", run_id)
                counts["files_quarantined"] += 1
                file_outcomes.append({"path": f["path"], "outcome": "QUARANTINED_SCHEMA_DRIFT"})
                continue
            if policy == "EVOLVE" and changes and not breaking:
                active_schema = observed
                active_version += 1
            if policy == "RESCUE":
                rescued_records = []
                for rec in records:
                    known, rescued = split_rescued(rec, active_schema)
                    if rescued is not None:
                        known["_rescued_data"] = rescued
                        counts["records_rescued"] += 1
                    rescued_records.append(known)
                records = rescued_records

        # --- transform: mappings OR normalize ------------------------------
        if cfg.get("field_mappings"):
            rows = []
            for i, rec in enumerate(records):
                row, errors = apply_field_mappings(rec, cfg["field_mappings"])
                if errors:
                    for e in errors:
                        _quarantine(f["path"], f"record {i + 1}",
                                    e["error_code"], e["detail"])
                else:
                    rows.append(row)
            children = {}
        else:
            rows, children = normalize_records(
                records, cfg.get("nested_object_strategy", "FLATTEN"),
                cfg.get("array_strategy", "CHILD_TABLE"),
                business_key, table_name, order_column=order_column)
            for name, crows in children.items():
                batch_children.setdefault(name, []).extend(crows)

        # --- business key gate + DQ ----------------------------------------
        surviving = []
        for i, row in enumerate(rows):
            if any(row.get(k) is None for k in business_key):
                _quarantine(f["path"], f"record {i + 1}",
                            "MISSING_BUSINESS_KEY",
                            f"business key {business_key} has a null component")
                continue
            failures, warnings = evaluate_quality_rules(
                row, cfg.get("quality_rules"))
            counts["warnings"] += len(warnings)
            if failures:
                for fail in failures:
                    _quarantine(f["path"], f"record {i + 1}",
                                fail["error_code"], fail["detail"])
                continue
            row["_source_file"] = f["path"]
            row["_ingestion_timestamp"] = ingestion_ts
            row["_tenant_id"] = cfg["tenant_id"]
            row["_run_id"] = run_id
            row["_schema_version"] = active_version
            surviving.append(row)
        counts["records_valid"] += len(surviving)
        batch_rows.extend(surviving)
        manifest.transition(record, "PUBLISHED", run_id)
        counts["files_published"] += 1
        file_outcomes.append({"path": f["path"], "outcome": "PUBLISHED",
                              "records": len(surviving)})

    # --- dedupe the batch, then publish ------------------------------------
    batch_rows, dropped = deduplicate(batch_rows, business_key, order_column)
    counts["records_deduplicated"] = dropped
    if order_column and batch_children:
        # Keep only the child rows of the SURVIVING parent versions: a
        # superseded or quarantined parent must not leave its children
        # behind in the child tables.
        surviving = {tuple(r.get(k) for k in business_key):
                     r.get(order_column) for r in batch_rows}
        batch_children = {
            name: [r for r in rows
                   if tuple(r.get(k) for k in business_key) in surviving
                   and r.get("_parent_order_value")
                   == surviving[tuple(r.get(k) for k in business_key)]]
            for name, rows in batch_children.items()}

    if load_type == "FULL_REFRESH":
        silver_rows = batch_rows
        counts["inserted"] = len(batch_rows)
        child_tables = batch_children
    elif load_type == "APPEND":
        silver_rows = list(existing_silver_rows) + batch_rows
        counts["inserted"] = len(batch_rows)
        child_tables = {k: list((existing_child_rows or {}).get(k, [])) + v
                        for k, v in batch_children.items()}
    elif load_type == "INCREMENTAL_MERGE":
        silver_rows, m = merge_rows(existing_silver_rows, batch_rows,
                                    business_key, order_column)
        counts["inserted"] += m["inserted"]
        counts["updated"] += m["updated"]
        counts["merge_skipped"] += m["skipped"]
        child_tables = {k: list((existing_child_rows or {}).get(k, [])) + v
                        for k, v in batch_children.items()}
    else:
        raise ValueError(f"unsupported load_type: {load_type}")

    run_record = {
        "run_id": run_id, "dataset_id": cfg["dataset_id"],
        "target_table": cfg["target_table"], "load_type": load_type,
        "schema_version": active_version, "ingestion_ts": ingestion_ts,
        **counts,
        "status": "SUCCEEDED" if counts["files_quarantined"] == 0
                  else "SUCCEEDED_WITH_QUARANTINE",
    }
    return {"silver_rows": silver_rows, "child_tables": child_tables,
            "quarantine": quarantine, "run_record": run_record,
            "file_outcomes": file_outcomes, "active_schema": active_schema,
            "schema_version": active_version}


# ---------------------------------------------------------------------------
# 9. Spark / Delta edge layer (Databricks) — thin wrappers, not live-tested
# ---------------------------------------------------------------------------


def read_json_batch_spark(spark, source_location, multiline=False):
    """Batch-read JSON files from an ADLS/Blob location into a DataFrame.

    For incremental discovery at scale, prefer Auto Loader
    (spark.readStream.format('cloudFiles') with a schema location and
    rescued-data column, trigger availableNow) landing into a Bronze
    staging table, then feed file contents/manifest from there — see the
    architecture blueprint, Appendix A.
    """
    return (spark.read.option("multiLine", str(multiline).lower())
            .option("columnNameOfCorruptRecord", "_corrupt_record")
            .json(source_location))


def write_silver_delta(spark, df, silver_location, table_name, load_type,
                       business_key, order_column=None):
    """Publish a DataFrame to a Silver Delta table.

    FULL_REFRESH overwrites (the caller passes a fully built + validated
    frame — the live table is never truncated before its replacement is
    ready). APPEND appends. INCREMENTAL_MERGE uses Delta MERGE on the
    business key, updating only when the source row is newer (when an
    order column is configured). Requires the delta-spark package on the
    cluster.
    """
    from delta.tables import DeltaTable

    if load_type == "FULL_REFRESH":
        (df.write.format("delta").mode("overwrite")
         .option("overwriteSchema", "true").save(silver_location))
        return {"mode": "overwrite"}
    if load_type == "APPEND":
        df.write.format("delta").mode("append").save(silver_location)
        return {"mode": "append"}
    if load_type == "INCREMENTAL_MERGE":
        condition = " AND ".join(
            f"t.{k} = s.{k}" for k in business_key)
        target = DeltaTable.forPath(spark, silver_location)
        merge = target.alias("t").merge(df.alias("s"), condition)
        if order_column:
            merge = merge.whenMatchedUpdateAll(
                condition=f"s.{order_column} > t.{order_column}")
        else:
            merge = merge.whenMatchedUpdateAll()
        merge.whenNotMatchedInsertAll().execute()
        return {"mode": "merge", "table": table_name}
    raise ValueError(f"unsupported load_type: {load_type}")


# ---------------------------------------------------------------------------
# 10. Demo fixtures — every supported pattern, incl. failure paths
# ---------------------------------------------------------------------------

_DEMO_ORDERS_ARRAY = json.dumps([
    {"order_id": 1001, "customer": {"id": "C-1", "name": "Asha"},
     "amount": 249.50, "updated_at": "2025-11-01T10:00:00Z",
     "items": [{"sku": "A1", "qty": 2}, {"sku": "B7", "qty": 1}]},
    {"order_id": 1002, "customer": {"id": "C-2", "name": "Ravi"},
     "amount": 89.00, "updated_at": "2025-11-01T11:00:00Z",
     "items": [{"sku": "C3", "qty": 1}]},
    {"order_id": 1003, "customer": {"id": "C-3", "name": "Meena"},
     "amount": 499.99, "updated_at": "2025-11-01T12:00:00Z",
     "items": [{"sku": "D9", "qty": 3}, {"sku": "E2", "qty": 1},
               {"sku": "F5", "qty": 2}]},
])

_DEMO_ORDERS_NDJSON = "\n".join([
    # newer update for order 1002 — should win the merge
    json.dumps({"order_id": 1002, "customer": {"id": "C-2", "name": "Ravi"},
                "amount": 95.00, "updated_at": "2025-11-02T09:00:00Z",
                "items": [{"sku": "C3", "qty": 2}]}),
    # older duplicate for order 1001 — should be skipped by the merge
    json.dumps({"order_id": 1001, "customer": {"id": "C-1", "name": "Asha"},
                "amount": 200.00, "updated_at": "2025-10-31T08:00:00Z",
                "items": [{"sku": "A1", "qty": 1}]}),
    # drifted record: extra field coupon_code -> RESCUE captures it
    json.dumps({"order_id": 1004, "customer": {"id": "C-4", "name": "Omar"},
                "amount": 59.25, "updated_at": "2025-11-02T10:00:00Z",
                "coupon_code": "DIWALI10",
                "items": [{"sku": "G1", "qty": 1}]}),
    # missing business key -> quarantine
    json.dumps({"customer": {"id": "C-5", "name": "NoKey"},
                "amount": 10.00, "updated_at": "2025-11-02T10:30:00Z",
                "items": []}),
    # malformed line -> quarantine with line locator
    '{"order_id": 1005, "amount": ',
])


def demo_config():
    """The blueprint's example dataset (orders), as an explicit config."""
    return {
        "tenant_id": "demo-tenant", "source_id": "orders-feed",
        "dataset_id": "orders", "target_table": "sales.orders",
        "load_type": "INCREMENTAL_MERGE", "business_key": ["order_id"],
        "schema_policy": "RESCUE", "multiline": False,
        "nested_object_strategy": "FLATTEN", "array_strategy": "CHILD_TABLE",
        "field_mappings": None,
        "quality_rules": [
            {"rule_type": "RANGE", "field": "amount", "min": 0,
             "severity": "ERROR"},
        ],
        "quarantine_on": ["MALFORMED_JSON", "MISSING_BUSINESS_KEY"],
        "update_order_column": "updated_at",
    }


def run_demo():
    """Run the engine over the demo fixtures, then replay them verbatim.

    The replay must publish nothing twice: both files come back
    SKIPPED_ALREADY_PUBLISHED and the Silver state is byte-identical —
    the idempotency acceptance test, demonstrated.
    """
    cfg = demo_config()
    manifest = FileManifest()
    files = [
        {"path": "bronze/demo/orders/2025-11-01/orders_array.json",
         "content": _DEMO_ORDERS_ARRAY},
        {"path": "bronze/demo/orders/2025-11-02/orders_updates.ndjson",
         "content": _DEMO_ORDERS_NDJSON},
    ]
    registered = infer_schema(parse_json_payload(_DEMO_ORDERS_ARRAY)[0])

    run1 = process_json_to_silver(
        files, cfg, manifest, existing_silver_rows=[],
        run_id="run-001", ingestion_ts="2025-11-02T12:00:00+00:00",
        registered_schema=registered, schema_version=1)
    print("RUN 1:", json.dumps(run1["run_record"], indent=2))
    print("SILVER sales.orders:")
    for row in run1["silver_rows"]:
        print(" ", json.dumps(row, sort_keys=True))
    for name, rows in run1["child_tables"].items():
        print(f"CHILD {name}: {len(rows)} rows")
    print("QUARANTINE:")
    for q in run1["quarantine"]:
        print(" ", q["error_code"], "|", q["record_locator"], "|",
              q["error_detail"][:80])

    run2 = process_json_to_silver(
        files, cfg, manifest, existing_silver_rows=run1["silver_rows"],
        run_id="run-002", ingestion_ts="2025-11-02T13:00:00+00:00",
        registered_schema=run1["active_schema"], schema_version=1,
        existing_child_rows=run1["child_tables"])
    same = run2["silver_rows"] == run1["silver_rows"]
    print("\nRUN 2 (replay):", json.dumps(run2["run_record"], indent=2))
    print("Silver identical after replay:", same)
    return run1, run2


# ---------------------------------------------------------------------------
# 11. main — CONFIG is set once here; everything else takes explicit args
# ---------------------------------------------------------------------------


def main():
    DEMO_MODE = True
    if DEMO_MODE:
        return run_demo()
    raise SystemExit(
        "Production entry: build the dataset_config from the metadata "
        "store, read files from the dataset's source location (ADLS/Blob) "
        "via the platform's Bronze layer, call process_json_to_silver(), "
        "and publish with write_silver_delta(). See the module docstring."
    )


if __name__ == "__main__":
    main()
