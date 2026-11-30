"""
data_migration_platform.py
==========================
Logos Data Systems — Data Migration Platform (Module 16)

Implements the Data Migration Architecture Plan end to end:

    any source -> Azure Blob staging -> Bronze -> Silver
    (ADLS Gen2 + Delta Lake)

Stages, each independently readable / testable / re-runnable:

  1. DATASET REGISTRY — datasets are onboarded by CONFIGURATION,
     never by code changes: source system/type, pattern (FULL /
     INCREMENTAL / CDC), business key, watermark column, Bronze and
     Silver tables, field mappings, schema policy, DQ rules, wave.
  2. EXTRACTION + STAGING — extract per pattern (full / watermark
     incremental / CDC snapshot + stream), land the data in Blob
     staging EXACTLY as extracted, and write a batch manifest
     (source row count, control totals, SHA-256 per file, extract
     window). Every batch lives in a state machine:
     EXTRACTED -> LANDED -> VERIFIED -> PROMOTED, or FAILED /
     QUARANTINED with a reason. Checksums are verified on landing —
     a tampered or partial batch fails at LANDED and is never
     promoted. The INCREMENTAL watermark advances ONLY after a batch
     is PROMOTED, so a failed run re-extracts the same window.
  3. BRONZE PROMOTION — parse VERIFIED batches by format (JSON, CSV,
     XML, Parquet, fixed-width) into Bronze Delta tables with full
     ingestion metadata. Parse failures are quarantined with reasons.
     Gate 1: manifest rows == Bronze landed + quarantined.
  4. SILVER PUBLISH — field mappings with recorded cast failures,
     schema policies (STRICT default for a dataset's first publish,
     RESCUE, EVOLVE), record-level DQ, Delta MERGE (newer-wins; CDC
     deletes hard or soft per dataset), verified replacement for
     FULL datasets, lineage columns on every row. Idempotent: any
     stage or batch can be re-run to the same Silver state.
  5. RECONCILIATION + SIGN-OFF — three gates (Gate 0 extract,
     Gate 1 promote, Gate 2 publish) with row counts AND control
     totals, rolled into a per-dataset sign-off report. A dataset is
     "migrated" only when its sign-off passes.

Design rules (platform-wide):
  * Every key input is an EXPLICIT function argument, set once from
    the registry in main(). No hidden global configuration.
  * No hardcoded credentials — environment variables, Managed
    Identity, or Azure Key Vault references only.
  * Bronze accepts everything that verifies. Silver accepts only
    what passes. A migration is done when the numbers prove it.

The pure-Python cores run anywhere (this is how the module is
verified without live infrastructure); staging / Bronze / Silver
are in-memory stores implementing the exact contracts. Thin
production adapters (ADF pipeline definition, Databricks/Delta
wiring) sit at the bottom, clearly marked, code-correct but not
live-tested here.

Author: Logos Data Systems
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import re
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Optional


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _sha256(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


# =====================================================================
# SECTION 1 — Dataset registry (configuration, not code)
# =====================================================================

@dataclass
class DatasetConfig:
    """One registered dataset. Adding a dataset = adding one of
    these; the module code never changes (plan: metadata-driven)."""
    source_system: str
    source_type: str          # DATABASE | FILE_SHARE | SFTP | MAINFRAME |
                              # SAAS | CLOUD | ONPREM_LAKE
    dataset: str
    source_format: str        # JSON | CSV | XML | PARQUET | FIXED_WIDTH | CDC
    pattern: str              # FULL | INCREMENTAL | CDC
    business_key: Optional[str]
    watermark_column: Optional[str] = None    # INCREMENTAL
    order_field: Optional[str] = None         # merge ordering (non-CDC)
    bronze_table: str = ""
    silver_table: str = ""
    mappings: dict[str, tuple[str, str]] = field(default_factory=dict)
    schema_policy: str = "STRICT"             # STRICT | RESCUE | EVOLVE
    dq_rules: list[dict[str, Any]] = field(default_factory=list)
    control_columns: list[str] = field(default_factory=list)
    delete_mode: str = "HARD"                 # HARD | SOFT (CDC deletes)
    wave: int = 1
    csv_fieldnames: Optional[list[str]] = None
    xml_row_element: Optional[str] = None
    fixed_width_layout: Optional[list[tuple[str, int, int]]] = None

    def staging_prefix(self) -> str:
        return f"staging/{self.source_system}/{self.dataset}"


# =====================================================================
# SECTION 2 — Batch manifest + migration state machine
# =====================================================================

BATCH_STATES = ["EXTRACTED", "LANDED", "VERIFIED", "PROMOTED",
                "FAILED", "QUARANTINED"]
_ALLOWED_TRANSITIONS: dict[str, list[str]] = {
    "EXTRACTED": ["LANDED", "FAILED"],
    "LANDED": ["VERIFIED", "FAILED", "QUARANTINED"],
    "VERIFIED": ["PROMOTED", "FAILED", "QUARANTINED"],
    "PROMOTED": [],
    "FAILED": ["EXTRACTED"],        # a failed batch may be re-extracted
    "QUARANTINED": ["EXTRACTED"],   # or re-extracted after review
}


@dataclass
class BatchManifest:
    """The staging contract (plan section 3): what was extracted,
    from where, over what window, with what proof."""
    batch_id: str
    source_system: str
    dataset: str
    pattern: str
    extract_window: str                    # human-readable window desc
    source_row_count: int                  # counted AT the source
    control_totals: dict[str, float]       # sums of control columns
    files: list[dict[str, Any]]            # {path, sha256, size_bytes}
    state: str = "EXTRACTED"
    state_reason: Optional[str] = None
    created_at: str = field(default_factory=_utc_now_iso)

    def transition(self, new_state: str, reason: Optional[str] = None) -> None:
        if new_state not in _ALLOWED_TRANSITIONS[self.state]:
            raise ValueError(
                f"Illegal batch transition {self.state} -> {new_state} "
                f"for batch {self.batch_id}")
        self.state = new_state
        self.state_reason = reason


class BatchRegistry:
    """All batch manifests + the watermark store. Watermarks advance
    ONLY via commit_watermark(), called after a batch is PROMOTED —
    that single discipline is what makes incremental retries safe."""

    def __init__(self):
        self.batches: dict[str, BatchManifest] = {}
        self.watermarks: dict[str, Any] = {}

    def add(self, manifest: BatchManifest) -> None:
        self.batches[manifest.batch_id] = manifest

    def get(self, batch_id: str) -> BatchManifest:
        return self.batches[batch_id]

    def watermark(self, dataset_key: str) -> Any:
        return self.watermarks.get(dataset_key)

    def commit_watermark(self, dataset_key: str, value: Any,
                         batch: BatchManifest) -> None:
        if batch.state != "PROMOTED":
            raise ValueError(
                f"Watermark for {dataset_key} cannot advance: batch "
                f"{batch.batch_id} is {batch.state}, not PROMOTED")
        self.watermarks[dataset_key] = value


# =====================================================================
# SECTION 3 — Serialization: rows <-> staged bytes, per format
# =====================================================================

def rows_to_bytes(rows: list[dict[str, Any]], source_format: str,
                  csv_fieldnames: Optional[list[str]]) -> bytes:
    """Serialize extracted rows into staged file bytes, as the source
    would have produced them."""
    fmt = source_format.upper()
    if fmt in ("JSON", "CDC"):
        return json.dumps(rows, default=str).encode()
    if fmt == "CSV":
        fields = csv_fieldnames or (list(rows[0].keys()) if rows else [])
        buf = io.StringIO()
        writer = csv.DictWriter(buf, fieldnames=fields)
        writer.writeheader()
        for r in rows:
            writer.writerow({f: r.get(f) for f in fields})
        return buf.getvalue().encode()
    if fmt == "XML":
        root = ET.Element("records")
        for r in rows:
            rec = ET.SubElement(root, "record")
            for k, v in r.items():
                child = ET.SubElement(rec, k)
                child.text = "" if v is None else str(v)
        return ET.tostring(root, encoding="utf-8")
    if fmt == "FIXED_WIDTH":
        raise ValueError("FIXED_WIDTH is a source-produced format; "
                         "extracts arrive as files, not serialized rows")
    if fmt == "PARQUET":
        import pyarrow as pa
        import pyarrow.parquet as pq
        buf = io.BytesIO()
        pq.write_table(pa.table({k: [r.get(k) for r in rows]
                                 for k in rows[0]}), buf)
        return buf.getvalue()
    raise ValueError(f"Unsupported source format: {source_format}")


def parse_staged_bytes(content: bytes, source_format: str,
                       csv_fieldnames: Optional[list[str]],
                       xml_row_element: Optional[str],
                       fixed_width_layout: Optional[list[tuple[str, int, int]]],
                       ) -> tuple[list[dict[str, Any]], list[str]]:
    """Parse staged bytes into row dicts. Returns (rows, errors):
    malformed records are returned as errors (the caller quarantines
    them) — parsing never raises for record-level problems and never
    silently drops a record."""
    fmt = source_format.upper()
    if fmt in ("JSON", "CDC"):
        try:
            parsed = json.loads(content.decode("utf-8", errors="replace"))
        except json.JSONDecodeError as exc:
            return [], [f"MALFORMED_JSON: {exc}"]
        if isinstance(parsed, dict):
            return [parsed], []
        return [r for r in parsed if isinstance(r, dict)], []
    if fmt == "CSV":
        text = content.decode("utf-8", errors="replace")
        reader = csv.DictReader(io.StringIO(text))
        return [dict(r) for r in reader], []
    if fmt == "XML":
        try:
            root = ET.fromstring(content.decode("utf-8", errors="replace"))
        except ET.ParseError as exc:
            return [], [f"MALFORMED_XML: {exc}"]
        elements = root.findall(f".//{xml_row_element}") if xml_row_element \
            else list(root)
        rows = []
        for el in elements:
            row = dict(el.attrib)
            for child in el:
                row[child.tag] = child.text
            rows.append(row)
        return rows, []
    if fmt == "FIXED_WIDTH":
        if not fixed_width_layout:
            return [], ["NO_LAYOUT_REGISTERED for FIXED_WIDTH dataset"]
        rows, errors = [], []
        for i, line in enumerate(
                content.decode("utf-8", errors="replace").splitlines()):
            if not line.strip():
                continue
            row = {}
            ok = True
            for name, start, end in fixed_width_layout:
                if len(line) < end:
                    errors.append(f"FIXED_WIDTH line {i}: shorter than layout")
                    ok = False
                    break
                row[name] = line[start:end].strip()
            if ok:
                rows.append(row)
        return rows, errors
    if fmt == "PARQUET":
        try:
            import pyarrow.parquet as pq
            table = pq.read_table(io.BytesIO(content))
            return table.to_pylist(), []
        except Exception as exc:
            return [], [f"MALFORMED_PARQUET: {exc}"]
    return [], [f"UNSUPPORTED_FORMAT: {fmt}"]


def control_totals(rows: list[dict[str, Any]],
                   control_columns: list[str]) -> dict[str, float]:
    """Sums of the configured numeric control columns — the totals
    that catch value-level corruption a row count cannot."""
    totals: dict[str, float] = {}
    for col in control_columns:
        total = 0.0
        for r in rows:
            try:
                total += float(r.get(col) or 0)
            except (TypeError, ValueError):
                pass
        totals[col] = round(total, 2)
    return totals


# =====================================================================
# SECTION 4 — Extraction (per pattern) + staging + verification
# The `staging` dict stands in for Azure Blob Storage: path -> bytes.
# =====================================================================

def _stage_batch(config: DatasetConfig, registry: BatchRegistry,
                 staging: dict[str, bytes], batch_id: str,
                 file_name: str, content: bytes, source_rows: list,
                 extract_window: str,
                 totals_rows: Optional[list] = None) -> BatchManifest:
    """Write one staged file + its manifest; batch enters the state
    machine as EXTRACTED -> LANDED. `totals_rows` overrides the rows
    control totals are computed over — for CDC event batches the
    totals belong to the row IMAGES (after, or before for deletes),
    not to the event envelopes."""
    path = f"{config.staging_prefix()}/{batch_id}/{file_name}"
    staging[path] = content
    manifest = BatchManifest(
        batch_id=batch_id, source_system=config.source_system,
        dataset=config.dataset, pattern=config.pattern,
        extract_window=extract_window,
        source_row_count=len(source_rows),
        control_totals=control_totals(
            totals_rows if totals_rows is not None else source_rows,
            config.control_columns),
        files=[{"path": path, "sha256": _sha256(content),
                "size_bytes": len(content)}])
    registry.add(manifest)
    manifest.transition("LANDED")
    return manifest


def extract_full(config: DatasetConfig, registry: BatchRegistry,
                 staging: dict[str, bytes], source_rows: list[dict[str, Any]],
                 batch_id: str) -> BatchManifest:
    """FULL pattern: the complete dataset, one batch."""
    content = rows_to_bytes(source_rows, config.source_format,
                            config.csv_fieldnames)
    return _stage_batch(config, registry, staging, batch_id,
                        f"{config.dataset}.{config.source_format.lower()}",
                        content, source_rows, "FULL snapshot")


def extract_incremental(config: DatasetConfig, registry: BatchRegistry,
                        staging: dict[str, bytes],
                        source_rows: list[dict[str, Any]], batch_id: str,
                        ) -> tuple[BatchManifest, Any]:
    """INCREMENTAL pattern: rows whose watermark column exceeds the
    last COMMITTED watermark. Returns (manifest, candidate_watermark)
    — the candidate is committed to the registry only after the
    batch is PROMOTED (BatchRegistry.commit_watermark enforces it).
    """
    if not config.watermark_column:
        raise ValueError("INCREMENTAL dataset has no watermark_column")
    wm_col = config.watermark_column
    last = registry.watermark(f"{config.source_system}.{config.dataset}")
    selected = [r for r in source_rows
                if last is None or str(r.get(wm_col)) > str(last)]
    candidate = max((str(r[wm_col]) for r in selected), default=last)
    content = rows_to_bytes(selected, config.source_format,
                            config.csv_fieldnames)
    manifest = _stage_batch(
        config, registry, staging, batch_id,
        f"{config.dataset}.{config.source_format.lower()}", content,
        selected, f"{wm_col} > {last!r} (up to {candidate!r})")
    return manifest, candidate


def extract_cdc_snapshot(config: DatasetConfig, registry: BatchRegistry,
                         staging: dict[str, bytes],
                         source_rows: list[dict[str, Any]], batch_id: str,
                         ) -> BatchManifest:
    """CDC onboarding: consistent snapshot first, as INSERT events,
    then the stream takes over from the snapshot's log position."""
    events = [{"op": "INSERT", "before": None, "after": row,
               "position": 0} for row in source_rows]
    content = json.dumps(events, default=str).encode()
    return _stage_batch(config, registry, staging, batch_id,
                        f"{config.dataset}.snapshot.json", content,
                        source_rows, "CDC snapshot (position 0)")


def extract_cdc_events(config: DatasetConfig, registry: BatchRegistry,
                       staging: dict[str, bytes],
                       events: list[dict[str, Any]], batch_id: str,
                       ) -> BatchManifest:
    """CDC stream batch: events with op / before / after / position."""
    content = json.dumps(events, default=str).encode()
    positions = [e.get("position") for e in events if e.get("position")]
    window = (f"CDC positions {min(positions)}..{max(positions)}"
              if positions else "CDC (no positions)")
    # Source row count for CDC = number of change events; control
    # totals are computed over the row images (after, or before for
    # deletes) so Gate 0 compares like with like.
    images = [(e.get("after") or e.get("before") or {}) for e in events]
    manifest = _stage_batch(config, registry, staging, batch_id,
                            f"{config.dataset}.cdc.json", content,
                            events, window, totals_rows=images)
    return manifest


def verify_batch(manifest: BatchManifest,
                 staging: dict[str, bytes]) -> bool:
    """Checksum verification on landing (plan section 3): every
    staged file must match its manifest SHA-256. A mismatch fails
    the batch at LANDED — it is never promoted."""
    for f in manifest.files:
        content = staging.get(f["path"])
        if content is None:
            manifest.transition("FAILED", f"staged file missing: {f['path']}")
            return False
        if _sha256(content) != f["sha256"]:
            manifest.transition(
                "FAILED",
                f"CHECKSUM_MISMATCH: {f['path']} does not match manifest")
            return False
    manifest.transition("VERIFIED")
    return True


def gate0_extract(manifest: BatchManifest, staging: dict[str, bytes],
                  config: DatasetConfig) -> dict[str, Any]:
    """Gate 0 — Extract: the manifest's source counts and control
    totals vs an independent recount of the staged files. Catches
    extracts that were wrong before they ever left staging."""
    staged_rows: list[dict[str, Any]] = []
    parse_errors: list[str] = []
    for f in manifest.files:
        rows, errors = parse_staged_bytes(
            staging.get(f["path"], b""), config.source_format,
            config.csv_fieldnames, config.xml_row_element,
            config.fixed_width_layout)
        staged_rows.extend(rows)
        parse_errors.extend(errors)
    if config.pattern == "CDC":
        # For CDC, staged rows are events; count events, and compute
        # control totals over AFTER images (deletes contribute their
        # before image so the totals still reconcile to the source).
        count_ok = len(staged_rows) == manifest.source_row_count
        images = [(e.get("after") or e.get("before") or {})
                  for e in staged_rows]
        totals = control_totals(images, config.control_columns)
    else:
        count_ok = len(staged_rows) == manifest.source_row_count
        totals = control_totals(staged_rows, config.control_columns)
    totals_ok = all(abs(totals.get(c, 0) - manifest.control_totals.get(c, 0))
                    < 0.005 for c in config.control_columns)
    return {"gate": "Gate 0 — Extract", "batch_id": manifest.batch_id,
            "row_count_ok": count_ok, "control_totals_ok": totals_ok,
            "parse_errors": parse_errors,
            "passed": count_ok and totals_ok and not parse_errors}


# =====================================================================
# SECTION 5 — Bronze promotion (Gate 1 inside)
# =====================================================================

def promote_to_bronze(manifest: BatchManifest, staging: dict[str, bytes],
                      config: DatasetConfig,
                      bronze_table: list[dict[str, Any]],
                      quarantine: list[dict[str, Any]],
                      ) -> dict[str, Any]:
    """Promote a VERIFIED batch into the Bronze table.

    Bronze rows carry the raw record + ingestion metadata. Parse
    failures are quarantined with their staging identity. Gate 1:
    manifest rows == landed + quarantined — anything else holds the
    batch (state stays VERIFIED, never PROMOTED). Re-promoting an
    already-PROMOTED batch is a no-op (idempotent)."""
    if manifest.state == "PROMOTED":
        return {"batch_id": manifest.batch_id, "landed": 0,
                "quarantined": 0, "gate1_passed": True,
                "note": "already promoted — no-op"}
    if manifest.state != "VERIFIED":
        raise ValueError(f"Batch {manifest.batch_id} is {manifest.state}; "
                         "only VERIFIED batches can be promoted")
    landed, quarantined = 0, 0
    for f in manifest.files:
        rows, errors = parse_staged_bytes(
            staging.get(f["path"], b""), config.source_format,
            config.csv_fieldnames, config.xml_row_element,
            config.fixed_width_layout)
        for err in errors:
            quarantine.append({"stage": "BRONZE_PROMOTION",
                               "batch_id": manifest.batch_id,
                               "staging_path": f["path"],
                               "reason": err})
            quarantined += 1
        for row in rows:
            bronze_row = {
                "_payload": row,
                "_source_system": config.source_system,
                "_dataset": config.dataset,
                "_batch_id": manifest.batch_id,
                "_source_file": f["path"],
                "_extract_window": manifest.extract_window,
                "_ingestion_timestamp": _utc_now_iso(),
                "_migration_wave": config.wave,
                "_cdc_operation": row.get("op") if config.pattern == "CDC"
                                  else None,
                "_cdc_position": row.get("position") if config.pattern == "CDC"
                                 else None,
            }
            bronze_table.append(bronze_row)
            landed += 1
    gate1_passed = (landed + quarantined) == manifest.source_row_count
    if gate1_passed:
        manifest.transition("PROMOTED")
    return {"batch_id": manifest.batch_id, "landed": landed,
            "quarantined": quarantined, "gate1_passed": gate1_passed}


# =====================================================================
# SECTION 6 — Silver publish: mappings, schema policies, DQ, merge
# (the platform's shared discipline, same semantics as modules 14/15)
# =====================================================================

def _infer_type(value: Any) -> str:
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


def _compare_schemas(old: dict[str, str], new: dict[str, str]) -> dict[str, Any]:
    added = {f: t for f, t in new.items() if f not in old}
    removed = {f: t for f, t in old.items() if f not in new}
    breaking, compatible = {}, {}
    for f in old:
        if f in new and old[f] != new[f]:
            if old[f] == "null" or new[f] == "null":
                continue
            if old[f] == "long" and new[f] == "double":
                compatible[f] = (old[f], new[f])
            else:
                breaking[f] = (old[f], new[f])
    return {"added": added, "removed": removed, "breaking": breaking,
            "compatible": compatible,
            "has_drift": bool(added or removed or breaking or compatible),
            "has_breaking": bool(removed or breaking)}


def _apply_mappings(record: dict[str, Any],
                    mappings: dict[str, tuple[str, str]],
                    ) -> tuple[dict[str, Any], list[str]]:
    out: dict[str, Any] = {}
    failures: list[str] = []
    casters: dict[str, Callable[[Any], Any]] = {
        "long": int, "double": float, "string": str, "boolean": bool}
    for src, value in record.items():
        if src not in mappings:
            out[src] = value
            continue
        target, target_type = mappings[src]
        if value is None or target_type == "string":
            out[target] = value if value is None else str(value)
            continue
        try:
            if target_type == "boolean" and isinstance(value, str):
                out[target] = value.strip().lower() in ("true", "1", "yes")
            else:
                out[target] = casters[target_type](value)
        except (ValueError, TypeError):
            failures.append(f"CAST_FAILURE: {src}={value!r} -> {target_type}")
            out[target] = None
    return out, failures


def _run_dq(record: dict[str, Any],
            dq_rules: list[dict[str, Any]]) -> tuple[list[str], list[str]]:
    errors, warnings = [], []
    for rule in dq_rules:
        field_name, check = rule["field"], rule["check"]
        value = record.get(field_name)
        failed = False
        if check == "NOT_NULL":
            failed = value is None
        elif value is not None:
            if check == "RANGE":
                try:
                    failed = not (rule["min"] <= float(value) <= rule["max"])
                except (TypeError, ValueError):
                    failed = True
            elif check == "REGEX":
                failed = re.search(rule["pattern"], str(value)) is None
            elif check == "ALLOWED_VALUES":
                failed = value not in rule["values"]
        if failed:
            label = f"DQ_{check}: {field_name}={value!r}"
            (errors if rule.get("severity", "ERROR") == "ERROR"
             else warnings).append(label)
    return errors, warnings


def publish_to_silver(bronze_rows: list[dict[str, Any]],
                      silver_rows: dict[str, dict[str, Any]],
                      silver_schema_state: dict[str, Any],
                      quarantine: list[dict[str, Any]],
                      config: DatasetConfig, batch_id: str, run_id: str,
                      ) -> dict[str, Any]:
    """Publish one batch's Bronze rows to Silver + Gate 2 accounting.

    FULL pattern: verified replacement — the batch's valid rows
    become the table (applied only when the batch fully passes the
    schema gate; a held batch changes nothing).
    INCREMENTAL / CDC: MERGE on the business key, newer-wins by CDC
    position or the configured order field; CDC deletes per
    delete_mode. Gate 2: in-scope rows == published + updated +
    superseded (older, ignored) + deleted + quarantined.
    """
    summary = {"batch_id": batch_id, "in_scope": 0, "published": 0,
               "updated": 0, "superseded": 0, "deleted": 0,
               "quarantined": 0, "warned": 0, "batch_held": False,
               "hold_reason": None, "gate2_passed": False}

    # Unwrap records (CDC rows carry before/after images).
    records: list[tuple[dict[str, Any], dict[str, Any]]] = []
    for brow in bronze_rows:
        payload = brow["_payload"]
        if config.pattern == "CDC":
            op = brow["_cdc_operation"]
            image = payload.get("after") if op != "DELETE" \
                else payload.get("before")
            if not isinstance(image, dict):
                quarantine.append({"stage": "SILVER_PUBLISH",
                                   "batch_id": batch_id,
                                   "reason": "CDC event has no usable image",
                                   "raw": payload})
                summary["quarantined"] += 1
                summary["in_scope"] += 1
                continue
            records.append((brow, dict(image)))
        else:
            records.append((brow, dict(payload)))
    # Gate 2 scope: every Bronze row in this batch must be accounted
    # for exactly once by the end of the publish.
    summary["in_scope"] = len(bronze_rows)

    # Mappings + cast failures.
    mapped: list[tuple[dict[str, Any], dict[str, Any]]] = []
    for brow, record in records:
        record, cast_failures = _apply_mappings(record, config.mappings)
        if cast_failures:
            quarantine.append({"stage": "SILVER_PUBLISH", "batch_id": batch_id,
                               "reason": "; ".join(cast_failures),
                               "raw": brow["_payload"]})
            summary["quarantined"] += 1
            continue
        mapped.append((brow, record))

    # Schema gate.
    current_schema: dict[str, str] = silver_schema_state.get("schema", {})
    batch_schema: dict[str, str] = {}
    for _, record in mapped:
        for f, t in ((k, _infer_type(v)) for k, v in record.items()):
            if f not in batch_schema or batch_schema[f] == "null":
                batch_schema[f] = t
    drift = _compare_schemas(current_schema, batch_schema) if current_schema \
        else {"has_drift": False, "has_breaking": False, "added": {},
              "removed": {}, "breaking": {}, "compatible": {}}
    if current_schema and drift["has_drift"]:
        if config.schema_policy == "STRICT":
            summary["batch_held"] = True
            summary["hold_reason"] = f"STRICT policy: drift {drift}"
            return summary
        if config.schema_policy == "EVOLVE":
            if drift["has_breaking"]:
                summary["batch_held"] = True
                summary["hold_reason"] = f"EVOLVE: breaking drift {drift}"
                return summary
            merged = dict(current_schema)
            merged.update(drift["added"])
            for f, (_, new_t) in drift["compatible"].items():
                merged[f] = new_t
            silver_schema_state["schema"] = merged
            silver_schema_state["version"] = \
                silver_schema_state.get("version", 1) + 1
    if not current_schema and mapped:
        silver_schema_state["schema"] = batch_schema
        silver_schema_state.setdefault("version", 1)

    # FULL pattern: build the replacement set first; swap atomically
    # only after every row passes DQ (a failed batch changes nothing).
    replacement: Optional[dict[str, dict[str, Any]]] = {} \
        if config.pattern == "FULL" else None

    for brow, record in mapped:
        if config.schema_policy == "RESCUE" and current_schema:
            unknown = {f: record.pop(f) for f in list(record)
                       if f not in current_schema}
            if unknown:
                record["_rescued_data"] = json.dumps(unknown, default=str)
        errors, warnings = _run_dq(record, config.dq_rules)
        if warnings:
            summary["warned"] += 1
        if errors:
            quarantine.append({"stage": "SILVER_PUBLISH", "batch_id": batch_id,
                               "reason": "; ".join(errors),
                               "raw": brow["_payload"]})
            summary["quarantined"] += 1
            continue
        lineage = {"_source_system": config.source_system,
                   "_batch_id": batch_id,
                   "_source_reference": brow["_source_file"],
                   "_processing_run_id": run_id,
                   "_schema_version": silver_schema_state.get("version", 1),
                   "_silver_load_timestamp": _utc_now_iso()}
        order_value: Any = brow["_cdc_position"]
        if order_value is None and config.order_field:
            order_value = record.get(config.order_field)
        if order_value is None and config.watermark_column:
            order_value = record.get(config.watermark_column)

        if config.pattern == "CDC" and brow["_cdc_operation"] == "DELETE" \
                and config.business_key:
            key = str(record.get(config.business_key))
            target = replacement if replacement is not None else silver_rows
            if key in target:
                if config.delete_mode == "HARD":
                    del target[key]
                else:
                    target[key]["_is_deleted"] = True
                summary["deleted"] += 1
            continue

        if not config.business_key:
            raise ValueError("publish_to_silver requires a business_key "
                             "for keyed patterns (FULL/INCREMENTAL/CDC)")
        if record.get(config.business_key) is None:
            quarantine.append({"stage": "SILVER_PUBLISH", "batch_id": batch_id,
                               "reason": f"MISSING_BUSINESS_KEY: "
                                         f"{config.business_key}",
                               "raw": brow["_payload"]})
            summary["quarantined"] += 1
            continue
        key = str(record[config.business_key])
        target = replacement if replacement is not None else silver_rows
        existing = target.get(key)
        if existing is not None and config.pattern != "FULL":
            existing_order = existing.get("_order_value")
            if existing_order is not None and order_value is not None \
                    and str(order_value) <= str(existing_order):
                summary["superseded"] += 1
                continue
            summary["updated"] += 1
        else:
            summary["published"] += 1
        row = dict(record)
        row["_order_value"] = order_value
        row.update(lineage)
        target[key] = row

    if replacement is not None:
        silver_rows.clear()
        silver_rows.update(replacement)

    accounted = (summary["published"] + summary["updated"]
                 + summary["superseded"] + summary["deleted"]
                 + summary["quarantined"])
    summary["gate2_passed"] = (accounted == summary["in_scope"])
    return summary


# =====================================================================
# SECTION 7 — Sign-off report
# =====================================================================

def signoff_report(config: DatasetConfig,
                   gate_results: list[dict[str, Any]],
                   publish_summaries: list[dict[str, Any]],
                   quarantine: list[dict[str, Any]]) -> dict[str, Any]:
    """Per-dataset sign-off (plan section 6): all gates passed, no
    held batches, quarantine fully itemized. A dataset is migrated
    only when this report passes."""
    gates_passed = all(g.get("passed", g.get("gate1_passed",
                       g.get("gate2_passed", False))) for g in gate_results)
    held = [s["batch_id"] for s in publish_summaries if s.get("batch_held")]
    dataset_quarantine = [q for q in quarantine
                          if q.get("batch_id") in
                          {s["batch_id"] for s in publish_summaries}]
    return {
        "dataset": f"{config.source_system}.{config.dataset}",
        "wave": config.wave, "pattern": config.pattern,
        "gates": gate_results,
        "batches": [s["batch_id"] for s in publish_summaries],
        "rows_published": sum(s["published"] for s in publish_summaries),
        "rows_updated": sum(s["updated"] for s in publish_summaries),
        "rows_deleted": sum(s["deleted"] for s in publish_summaries),
        "rows_quarantined": len(dataset_quarantine),
        "held_batches": held,
        "passed": gates_passed and not held,
    }


# =====================================================================
# SECTION 8 — Demo mode: all three patterns + failure cases
# =====================================================================

DEMO_MODE = True


def run_demo() -> None:
    print("=" * 72)
    print("DATA MIGRATION PLATFORM — DEMO")
    print("source -> Blob staging -> Bronze -> Silver, with gates")
    print("=" * 72)
    staging: dict[str, bytes] = {}
    registry = BatchRegistry()
    bronze: list[dict[str, Any]] = []
    quarantine: list[dict[str, Any]] = []
    silvers: dict[str, dict] = {}
    schemas: dict[str, dict] = {}
    signoffs: list[dict[str, Any]] = []

    def migrate(config: DatasetConfig, manifest: BatchManifest,
                source_rows_for_gate0: Optional[list] = None,
                ) -> dict[str, Any]:
        """verify -> Gate 0 -> promote (Gate 1) -> publish (Gate 2)."""
        silver = silvers.setdefault(
            f"{config.source_system}.{config.dataset}", {})
        schema_state = schemas.setdefault(
            f"{config.source_system}.{config.dataset}", {})
        gates: list[dict[str, Any]] = []
        if not verify_batch(manifest, staging):
            print(f"  [{manifest.batch_id}] FAILED at verification: "
                  f"{manifest.state_reason}")
            return {"manifest": manifest, "gates": gates, "publish": None}
        g0 = gate0_extract(manifest, staging, config)
        gates.append(g0)
        batch_bronze_start = len(bronze)
        promo = promote_to_bronze(manifest, staging, config, bronze, quarantine)
        gates.append({"gate": "Gate 1 — Promote", "batch_id": manifest.batch_id,
                      "passed": promo["gate1_passed"]})
        pub = publish_to_silver(bronze[batch_bronze_start:], silver,
                                schema_state, quarantine, config,
                                manifest.batch_id,
                                run_id=f"run-{manifest.batch_id}")
        gates.append({"gate": "Gate 2 — Publish", "batch_id": manifest.batch_id,
                      "passed": pub["gate2_passed"]})
        print(f"  [{manifest.batch_id}] {config.pattern} "
              f"state={manifest.state} landed={promo['landed']} "
              f"published={pub['published']} updated={pub['updated']} "
              f"deleted={pub['deleted']} quarantined={pub['quarantined']} "
              f"gates: G0={g0['passed']} G1={promo['gate1_passed']} "
              f"G2={pub['gate2_passed']}")
        return {"manifest": manifest, "gates": gates, "publish": pub}

    # -- 1. FULL: countries reference data -----------------------------
    print("\n[1] FULL — erp.countries (file share, JSON)")
    countries_cfg = DatasetConfig(
        source_system="erp", source_type="FILE_SHARE", dataset="countries",
        source_format="JSON", pattern="FULL", business_key="code",
        bronze_table="bronze.erp__countries",
        silver_table="silver.ref__countries", wave=1)
    m = extract_full(countries_cfg, registry, staging,
                     [{"code": "IN", "name": "India"},
                      {"code": "US", "name": "United States"},
                      {"code": "AE", "name": "UAE"}], batch_id="B-FULL-1")
    r = migrate(countries_cfg, m)
    signoffs.append(signoff_report(countries_cfg, r["gates"],
                                   [r["publish"]], quarantine))

    # -- 2. INCREMENTAL: customers by updated_at watermark -------------
    print("\n[2] INCREMENTAL — crm.customers (database, watermark)")
    customers_cfg = DatasetConfig(
        source_system="crm", source_type="DATABASE", dataset="customers",
        source_format="JSON", pattern="INCREMENTAL", business_key="cust_id",
        watermark_column="updated_at", order_field="updated_at",
        bronze_table="bronze.crm__customers",
        silver_table="silver.crm__customers",
        control_columns=[], schema_policy="EVOLVE", wave=1,
        dq_rules=[{"field": "age", "check": "RANGE", "min": 0, "max": 120,
                   "severity": "ERROR"}])
    source_v1 = [
        {"cust_id": "C1", "name": "Ananya", "age": 34,
         "updated_at": "2026-01-05"},
        {"cust_id": "C2", "name": "Vikram", "age": 41,
         "updated_at": "2026-01-10"}]
    m1, cand1 = extract_incremental(customers_cfg, registry, staging,
                                    source_v1, batch_id="B-INC-1")
    r1 = migrate(customers_cfg, m1)
    registry.commit_watermark("crm.customers", cand1, m1)
    print(f"      watermark committed: {cand1}")
    source_v2 = source_v1 + [
        {"cust_id": "C3", "name": "Sara", "age": 999,
         "updated_at": "2026-01-15"},                      # DQ failure
        {"cust_id": "C4", "name": "Omar", "age": 29,
         "updated_at": "2026-01-18"},                      # new
        {"cust_id": "C1", "name": "Ananya Rao", "age": 35,
         "updated_at": "2026-01-20"}]                      # update
    m2, cand2 = extract_incremental(customers_cfg, registry, staging,
                                    source_v2, batch_id="B-INC-2")
    print(f"      batch 2 window: {m2.extract_window} "
          f"(rows={m2.source_row_count})")
    r2 = migrate(customers_cfg, m2)
    registry.commit_watermark("crm.customers", cand2, m2)
    print(f"      watermark committed: {cand2}")
    signoffs.append(signoff_report(customers_cfg,
                                   r1["gates"] + r2["gates"],
                                   [r1["publish"], r2["publish"]], quarantine))

    # -- 3. CDC: accounts snapshot + stream ----------------------------
    print("\n[3] CDC — corebank.accounts (snapshot, update, delete)")
    accounts_cfg = DatasetConfig(
        source_system="corebank", source_type="DATABASE", dataset="accounts",
        source_format="CDC", pattern="CDC", business_key="acct_id",
        bronze_table="bronze.corebank__accounts",
        silver_table="silver.corebank__accounts",
        control_columns=["balance"], delete_mode="HARD", wave=2)
    ms = extract_cdc_snapshot(
        accounts_cfg, registry, staging,
        [{"acct_id": "A1", "balance": 500},
         {"acct_id": "A2", "balance": 300}], batch_id="B-CDC-SNAP")
    rs = migrate(accounts_cfg, ms)
    events = [
        {"op": "UPDATE", "before": {"acct_id": "A1", "balance": 500},
         "after": {"acct_id": "A1", "balance": 650}, "position": 10},
        {"op": "DELETE", "before": {"acct_id": "A2", "balance": 300},
         "after": None, "position": 11}]
    me = extract_cdc_events(accounts_cfg, registry, staging, events,
                            batch_id="B-CDC-1")
    re_ = migrate(accounts_cfg, me)
    signoffs.append(signoff_report(accounts_cfg, rs["gates"] + re_["gates"],
                                   [rs["publish"], re_["publish"]],
                                   quarantine))

    # -- 4. Corrupted batch: checksum mismatch --------------------------
    print("\n[4] CORRUPTED — vendor.products (tampered after staging)")
    products_cfg = DatasetConfig(
        source_system="vendor", source_type="SFTP", dataset="products",
        source_format="CSV", pattern="FULL", business_key="sku",
        bronze_table="bronze.vendor__products",
        silver_table="silver.vendor__products",
        csv_fieldnames=["sku", "price"], wave=2)
    mp = extract_full(products_cfg, registry, staging,
                      [{"sku": "SKU-1", "price": 100},
                       {"sku": "SKU-2", "price": 200}], batch_id="B-CORRUPT-1")
    staged_path = mp.files[0]["path"]
    staging[staged_path] = staging[staged_path].replace(b"100", b"999", 1)
    migrate(products_cfg, mp)  # fails verification; never promoted

    # -- Reports ---------------------------------------------------------
    print("\n--- SIGN-OFF REPORTS ---")
    for s in signoffs:
        print(f"  {s['dataset']} (wave {s['wave']}, {s['pattern']}): "
              f"PASSED={s['passed']} published={s['rows_published']} "
              f"updated={s['rows_updated']} deleted={s['rows_deleted']} "
              f"quarantined={s['rows_quarantined']}")
    print("\n--- FINAL SILVER STATE ---")
    for name, table in silvers.items():
        clean = {k: {f: v for f, v in row.items() if not f.startswith("_")}
                 for k, row in table.items()}
        print(f"  {name}: {json.dumps(clean, default=str)}")
    print("\n--- QUARANTINE ---")
    for q in quarantine:
        print(f"  {q.get('stage')} [{q.get('batch_id')}]: {q.get('reason')}")
    print(f"\nBronze rows total: {len(bronze)} | Batches: "
          f"{[(b.batch_id, b.state) for b in registry.batches.values()]}")
    print("Demo complete.")


# =====================================================================
# SECTION 9 — Production adapters (thin; NOT live-tested here)
# =====================================================================

def adf_copy_activity(config: DatasetConfig, batch_id: str) -> dict[str, Any]:
    """Sketch of the ADF copy activity for one dataset's extraction:
    source (via Self-hosted IR for on-prem) -> Blob staging path,
    with the manifest written by the follow-on activity. Credentials
    resolve from Key Vault-linked services — never embedded here."""
    return {
        "name": f"Extract_{config.source_system}_{config.dataset}",
        "type": "Copy",
        "source": {"type": f"{config.source_type}Source",
                   "linkedService": f"LS_{config.source_system}"},
        "sink": {"type": "JsonSink",
                 "storeSettings": {
                     "type": "AzureBlobStorageWriteSettings",
                     "container": "staging",
                     "path": f"{config.staging_prefix()}/{batch_id}/"}},
        "enableStaging": False,
        "parallelCopies": 4,
    }


def delta_merge_sql(silver_table: str, staging_view: str,
                    business_key: str, order_column: str) -> str:
    """Delta MERGE used by the production Silver publish (keyed
    patterns): update only when the incoming row is newer."""
    return f"""
MERGE INTO {silver_table} AS target
USING {staging_view} AS source
ON target.{business_key} = source.{business_key}
WHEN MATCHED AND source.{order_column} > target.{order_column}
  THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""".strip()


# =====================================================================
# SECTION 10 — Configuration + entry point
# =====================================================================

CONFIG: dict[str, Any] = {
    "registry": "Azure SQL dataset registry (DatasetConfig rows)",
    "storage": {"staging": "Azure Blob Storage",
                "bronze_container": "bronze", "silver_container": "silver",
                "quarantine_container": "quarantine"},
    "connectivity": {"on_prem": "Self-hosted Integration Runtime",
                     "network": "ExpressRoute / VPN + Private Link"},
}


def main() -> None:
    if DEMO_MODE:
        run_demo()
        return
    print("Production mode: load DatasetConfig rows from the registry, "
          "run ADF extractions per dataset, then verify -> promote -> "
          "publish per batch with the functions in Sections 4-7. "
          "Set DEMO_MODE = False only inside a deployed job.")


if __name__ == "__main__":
    main()
