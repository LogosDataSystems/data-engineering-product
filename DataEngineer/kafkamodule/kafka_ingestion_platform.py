"""
kafka_ingestion_platform.py
===========================
Logos Data Systems — Kafka Ingestion Platform (Module 15)

Implements the Kafka Ingestion Platform Architecture Plan end to end:

    sources -> connectors -> Kafka -> Bronze -> Silver
    (ADLS Gen2 + Delta Lake, medallion architecture)

Stages, each independently readable / testable / runnable:

  1. CONNECTORS — five source connectors publishing raw payloads into
     Kafka topics inside the standard envelope (payload never altered):
       * File      — JSON, CSV, XML, Parquet. Completion detection,
                     SHA-256 file identity, manifest registry skips
                     already-published files.
       * REST API  — JSON, XML. Pagination + cursor incremental
                     extraction; the cursor advances only after the
                     batch is published (resume-safe).
       * SFTP      — JSON, CSV, XML. Identical file semantics to the
                     File connector (one implementation, two doors).
       * Kafka     — JSON, Avro, Protobuf, text, binary. Byte-for-byte
                     bridge; registry schemas resolved at PROCESSING
                     time, never in transit.
       * Database  — relational snapshots + log-based CDC events
                     (INSERT / UPDATE / DELETE with before/after
                     images and a log position).
  2. KAFKA PUBLISHING — one raw topic per dataset
     (raw.<source>.<dataset>), message key = business key where one
     exists, dead-letter topic per dataset (dlq.<source>.<dataset>)
     for messages that exhaust the retry budget. Nothing is dropped
     silently.
  3. BRONZE LANDING — checkpointed consumption into Bronze Delta
     tables: payload exactly as received + ingestion metadata only.
     Dedupe on (topic, partition, offset); landing reconciliation
     (published vs landed). Malformed payloads are valid Bronze rows.
  4. BRONZE -> SILVER — parse by format, field mappings with recorded
     cast failures, schema-drift policies (STRICT / RESCUE / EVOLVE),
     record-level data quality, quarantine with reasons (replayable),
     Delta MERGE publish (newer-wins; CDC deletes hard or soft per
     table config), lineage columns on every Silver row, idempotent
     re-runs and full replays from Bronze.

Design rules (platform-wide):
  * Every key input is an EXPLICIT function argument, set once from
    CONFIG in main(). No hidden global configuration.
  * No hardcoded credentials — environment variables, Managed
    Identity, or Azure Key Vault references only.
  * Effectively-once, honestly labelled: no loss (acknowledged
    publishing, checkpointed landing, reconciliation) and no
    duplicate EFFECT (idempotent publish). The platform never claims
    exactly-once delivery.
  * Bronze accepts everything. Silver accepts only what passes.

The pure-Python cores run anywhere (this is how the module is
verified without live infrastructure). A local in-memory broker
implements the exact Kafka message contract (topics, partitions,
offsets, DLQ) for demo/tests; thin production adapters for
kafka-python / confluent-kafka, Spark Structured Streaming and Delta
Lake sit at the bottom of the file, clearly marked, code-correct but
not live-tested here (no JVM / broker on this machine).

Author: Logos Data Systems
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import re
import uuid
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Optional


# =====================================================================
# SECTION 0 — Standard envelope, message, local broker, producer
# =====================================================================

def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


@dataclass
class Envelope:
    """Standard metadata wrapped AROUND every payload (plan section 2).

    The payload itself is never altered in transit; the envelope is
    how Bronze lineage is possible later.
    """
    source_system: str
    dataset: str
    connector_type: str            # FILE | REST | SFTP | KAFKA | DATABASE
    source_format: str             # JSON | CSV | XML | PARQUET | AVRO |
                                   # PROTOBUF | TEXT | BINARY | CDC
    source_reference: str          # file path / URL+cursor / table / topic
    ingestion_id: str              # batch / run GUID
    message_key: Optional[str] = None      # business key where one exists
    event_time: Optional[str] = None       # source-provided, nullable
    file_checksum: Optional[str] = None    # file / SFTP sources
    cdc_operation: Optional[str] = None    # INSERT | UPDATE | DELETE
    cdc_position: Optional[int] = None     # log position (LSN) for CDC
    schema_version: Optional[int] = None   # registry-backed formats

    def topic_name(self) -> str:
        return f"raw.{self.source_system}.{self.dataset}"

    def dlq_topic_name(self) -> str:
        return f"dlq.{self.source_system}.{self.dataset}"


@dataclass
class KafkaMessage:
    """One message as it exists on a topic (after broker assignment)."""
    topic: str
    partition: int
    offset: int
    key: Optional[str]
    payload: bytes
    envelope: Envelope


class LocalBroker:
    """In-memory stand-in implementing the Kafka message contract:
    named topics, key-hash partitioning (round-robin when keyless),
    per-partition offsets, append-only reads. The production adapters
    at the bottom of this file swap this for a real cluster without
    changing any connector, landing, or processing code.
    """

    def __init__(self, partitions_per_topic: int = 3):
        self.partitions_per_topic = partitions_per_topic
        self._topics: dict[str, list[list[KafkaMessage]]] = {}
        self._rr: dict[str, int] = {}

    def _ensure(self, topic: str) -> list[list[KafkaMessage]]:
        if topic not in self._topics:
            self._topics[topic] = [[] for _ in range(self.partitions_per_topic)]
            self._rr[topic] = 0
        return self._topics[topic]

    def append(self, topic: str, key: Optional[str], payload: bytes,
               envelope: Envelope) -> tuple[int, int]:
        parts = self._ensure(topic)
        if key is not None:
            partition = int(hashlib.md5(key.encode()).hexdigest(), 16) \
                % self.partitions_per_topic
        else:
            partition = self._rr[topic] % self.partitions_per_topic
            self._rr[topic] += 1
        offset = len(parts[partition])
        parts[partition].append(KafkaMessage(
            topic=topic, partition=partition, offset=offset, key=key,
            payload=payload, envelope=envelope))
        return partition, offset

    def read(self, topic: str,
             after: Optional[dict[int, int]] = None) -> list[KafkaMessage]:
        """All messages after the given per-partition offsets
        (checkpoint semantics: `after[p]` = last consumed offset)."""
        if topic not in self._topics:
            return []
        after = after or {}
        out: list[KafkaMessage] = []
        for p, msgs in enumerate(self._topics[topic]):
            start = after.get(p, -1) + 1
            out.extend(msgs[start:])
        out.sort(key=lambda m: (m.partition, m.offset))
        return out

    def count(self, topic: str) -> int:
        if topic not in self._topics:
            return 0
        return sum(len(p) for p in self._topics[topic])

    def topics(self) -> list[str]:
        return sorted(self._topics)


def publish_messages(broker: LocalBroker, messages: list[tuple[Envelope, bytes]],
                     retry_budget: int,
                     fail_predicate: Optional[Callable[[Envelope, bytes], bool]] = None,
                     ) -> dict[str, Any]:
    """Publish (envelope, payload) pairs to their envelope's topic.

    A message that keeps failing after `retry_budget` attempts goes
    to the dataset's DLQ topic with the failure reason recorded in a
    wrapper envelope — nothing is dropped silently. `fail_predicate`
    simulates publish failures (tests / demo); production failures
    surface from the client library in the adapter.
    """
    published, dlq, attempts = 0, 0, 0
    for envelope, payload in messages:
        topic = envelope.topic_name()
        ok = False
        reason = ""
        for _ in range(max(1, retry_budget)):
            attempts += 1
            try:
                if fail_predicate is not None and fail_predicate(envelope, payload):
                    raise RuntimeError("simulated publish failure")
                broker.append(topic, envelope.message_key, payload, envelope)
                ok = True
                break
            except RuntimeError as exc:
                reason = str(exc)
        if ok:
            published += 1
        else:
            dlq_env = Envelope(
                source_system=envelope.source_system, dataset=envelope.dataset,
                connector_type=envelope.connector_type,
                source_format=envelope.source_format,
                source_reference=f"DLQ from {topic}: {reason}",
                ingestion_id=envelope.ingestion_id,
                message_key=envelope.message_key)
            broker.append(envelope.dlq_topic_name(), envelope.message_key,
                          payload, dlq_env)
            dlq += 1
    return {"published": published, "dlq": dlq, "attempts": attempts}


# =====================================================================
# SECTION 1 — Manifest registry (file identity) + schema registry
# =====================================================================

class ManifestRegistry:
    """File identity = source path + SHA-256 of contents. A file whose
    identity is already registered is skipped on re-scan, which makes
    connector re-runs and sweeper overlaps safe (plan section 2.1).
    Production: a Delta table; here: a dict with the same contract.
    """

    def __init__(self):
        self._seen: dict[str, dict[str, Any]] = {}

    @staticmethod
    def identity(source_reference: str, content: bytes) -> str:
        checksum = hashlib.sha256(content).hexdigest()
        return f"{source_reference}|{checksum}", checksum

    def is_published(self, source_reference: str, content: bytes) -> bool:
        identity, _ = self.identity(source_reference, content)
        return identity in self._seen

    def register(self, source_reference: str, content: bytes,
                 ingestion_id: str) -> str:
        identity, checksum = self.identity(source_reference, content)
        self._seen[identity] = {"checksum": checksum,
                                "ingestion_id": ingestion_id,
                                "registered_at": _utc_now_iso()}
        return checksum


class SchemaRegistry:
    """Stand-in for the Confluent / Azure Schema Registry: schema id
    -> ordered field list + version. Avro/Protobuf payloads are
    resolved against this AT PROCESSING TIME (plan section 2.4).
    """

    def __init__(self):
        self._schemas: dict[str, dict[str, Any]] = {}

    def register(self, schema_id: str, fields: list[str], version: int) -> None:
        self._schemas[schema_id] = {"fields": list(fields), "version": version}

    def get(self, schema_id: str) -> Optional[dict[str, Any]]:
        return self._schemas.get(schema_id)


# =====================================================================
# SECTION 2 — Connectors (each returns (Envelope, payload-bytes) pairs
# plus connector-specific state; publishing is Section 0's job)
# =====================================================================

def split_file_records(content: bytes, source_format: str,
                       xml_row_element: Optional[str],
                       ) -> list[bytes]:
    """Split a file's bytes into per-record payloads.

    JSON: object -> [whole]; array -> one per element; NDJSON -> per
    line. CSV: header consumed, one payload per data row (raw line).
    XML: one payload per row element (serialized). PARQUET: one
    payload per row (JSON bytes of the row dict — the Bronze payload
    for parquet is the row in canonical bytes; the original file is
    preserved via the manifest checksum). A file that cannot be split
    yields ONE payload (the whole file) — Bronze accepts it and the
    failure surfaces at processing, never at pickup.
    """
    fmt = source_format.upper()
    if fmt == "JSON":
        text = content.decode("utf-8", errors="replace").strip()
        try:
            parsed = json.loads(text)
            if isinstance(parsed, list):
                return [json.dumps(item).encode() for item in parsed]
            return [text.encode()]
        except json.JSONDecodeError:
            lines = [ln for ln in text.splitlines() if ln.strip()]
            # NDJSON if every line parses; otherwise one raw payload.
            try:
                for ln in lines:
                    json.loads(ln)
                return [ln.encode() for ln in lines]
            except json.JSONDecodeError:
                return [content]
    if fmt == "CSV":
        text = content.decode("utf-8", errors="replace")
        lines = [ln for ln in text.splitlines() if ln.strip()]
        return [ln.encode() for ln in lines[1:]] if len(lines) > 1 else []
    if fmt == "XML":
        try:
            root = ET.fromstring(content.decode("utf-8", errors="replace"))
            rows = root.findall(f".//{xml_row_element}") if xml_row_element \
                else list(root)
            return [ET.tostring(r, encoding="utf-8") for r in rows]
        except ET.ParseError:
            return [content]
    if fmt == "PARQUET":
        rows = read_parquet_rows(content)
        if rows is None:
            return [content]
        return [json.dumps(r, default=str).encode() for r in rows]
    return [content]


def read_parquet_rows(content: bytes) -> Optional[list[dict[str, Any]]]:
    """Parquet bytes -> row dicts via pyarrow when available.
    Returns None when pyarrow is missing or the bytes are unreadable
    (caller then treats the file as one opaque payload)."""
    try:
        import pyarrow.parquet as pq  # optional dependency
        table = pq.read_table(io.BytesIO(content))
        return table.to_pylist()
    except Exception:
        return None


def file_connector(files: list[tuple[str, bytes, bool]],
                   source_system: str, dataset: str, source_format: str,
                   connector_type: str,            # FILE or SFTP
                   manifest: ManifestRegistry,
                   business_key_field: Optional[str],
                   xml_row_element: Optional[str],
                   large_file_threshold_bytes: int,
                   ingestion_id: str,
                   ) -> dict[str, Any]:
    """File & SFTP connectors (identical semantics — plan 2.1 / 2.3).

    `files` = (path, content, completion_marker_present). A file with
    no completion signal is NOT picked up (it may still be uploading).
    Files above the size threshold publish a MANIFEST message only
    (plan Decision 4): envelope carries the checksum + URI, payload
    is the manifest JSON; bytes land directly in Bronze by reference.
    """
    messages: list[tuple[Envelope, bytes]] = []
    skipped_incomplete, skipped_duplicate, manifest_only = 0, 0, 0
    for path, content, complete in files:
        if not complete:
            skipped_incomplete += 1
            continue
        if manifest.is_published(path, content):
            skipped_duplicate += 1
            continue
        checksum = manifest.register(path, content, ingestion_id)
        if len(content) > large_file_threshold_bytes:
            manifest_payload = json.dumps({
                "__manifest__": True, "uri": path, "checksum": checksum,
                "size_bytes": len(content)}).encode()
            env = Envelope(source_system, dataset, connector_type,
                           source_format, path, ingestion_id,
                           file_checksum=checksum)
            messages.append((env, manifest_payload))
            manifest_only += 1
            continue
        for payload in split_file_records(content, source_format, xml_row_element):
            key = None
            if business_key_field and source_format.upper() == "JSON":
                try:
                    rec = json.loads(payload)
                    if isinstance(rec, dict) and business_key_field in rec:
                        key = str(rec[business_key_field])
                except json.JSONDecodeError:
                    pass
            env = Envelope(source_system, dataset, connector_type,
                           source_format, path, ingestion_id,
                           message_key=key, file_checksum=checksum)
            messages.append((env, payload))
    return {"messages": messages, "skipped_incomplete": skipped_incomplete,
            "skipped_duplicate": skipped_duplicate,
            "manifest_only": manifest_only}


def rest_connector(pages: list[dict[str, Any]],
                   source_system: str, dataset: str, source_format: str,
                   endpoint: str, business_key_field: Optional[str],
                   ingestion_id: str, start_cursor: Optional[str],
                   ) -> dict[str, Any]:
    """REST API connector core (plan 2.2).

    `pages` simulates the API's paginated responses in order:
    {"records": [...raw dicts or XML strings...], "next_cursor": str|None,
     "status": 200}. The connector emits one message per record and
    returns the cursor to commit — the CALLER stores the new cursor
    only after publish_messages() confirms the batch (resume-safe:
    a failed run re-reads from the last committed cursor).
    """
    messages: list[tuple[Envelope, bytes]] = []
    cursor = start_cursor
    for page in pages:
        if page.get("status", 200) != 200:
            # Rate-limited / error page: stop here; cursor stays at the
            # last good page so the next run resumes exactly here.
            return {"messages": messages, "next_cursor": cursor,
                    "stopped_on_status": page.get("status")}
        for record in page["records"]:
            if isinstance(record, (dict, list)):
                payload = json.dumps(record).encode()
                key = None
                if business_key_field and isinstance(record, dict) \
                        and business_key_field in record:
                    key = str(record[business_key_field])
            else:
                payload = str(record).encode()
                key = None
            env = Envelope(source_system, dataset, "REST", source_format,
                           f"{endpoint}?cursor={cursor}", ingestion_id,
                           message_key=key)
            messages.append((env, payload))
        cursor = page.get("next_cursor")
    return {"messages": messages, "next_cursor": cursor,
            "stopped_on_status": None}


def kafka_bridge(source_messages: list[tuple[Optional[str], bytes, dict[str, Any]]],
                 source_system: str, dataset: str, source_format: str,
                 source_topic: str, ingestion_id: str,
                 ) -> list[tuple[Envelope, bytes]]:
    """Kafka-native connector (plan 2.4): bridge external topic
    messages into the platform topic BYTE-FOR-BYTE. Payloads are never
    deserialized here; Avro/Protobuf schema versions ride in the
    envelope (from the source message headers) and are resolved at
    processing time. Partition keys are preserved (message_key).
    """
    out: list[tuple[Envelope, bytes]] = []
    for key, payload, headers in source_messages:
        env = Envelope(source_system, dataset, "KAFKA", source_format,
                       source_topic, ingestion_id, message_key=key,
                       schema_version=headers.get("schema_version"),
                       event_time=headers.get("event_time"))
        out.append((env, payload))
    return out


def database_snapshot(rows: list[dict[str, Any]],
                      source_system: str, dataset: str, table_name: str,
                      business_key_field: str, ingestion_id: str,
                      ) -> list[tuple[Envelope, bytes]]:
    """Database connector, snapshot / query mode (plan 2.5): each row
    becomes one message keyed by its primary key, marked as a CDC
    INSERT-equivalent so Silver MERGE treats it uniformly."""
    out: list[tuple[Envelope, bytes]] = []
    for row in rows:
        env = Envelope(source_system, dataset, "DATABASE", "CDC",
                       table_name, ingestion_id,
                       message_key=str(row[business_key_field]),
                       cdc_operation="INSERT")
        # Same {before, after} wrapper contract as CDC events, so one
        # parse path serves snapshots and streams alike.
        out.append((env, json.dumps({"before": None, "after": row},
                                     default=str).encode()))
    return out


def database_cdc(events: list[dict[str, Any]],
                 source_system: str, dataset: str, table_name: str,
                 business_key_field: str, ingestion_id: str,
                 ) -> list[tuple[Envelope, bytes]]:
    """Database connector, log-based CDC mode (plan 2.5).

    Each event: {"op": INSERT|UPDATE|DELETE, "before": {...}|None,
    "after": {...}|None, "position": int (log position / LSN),
    "event_time": iso}. The payload is the AFTER image (for DELETE,
    the BEFORE image — the last known state); the operation and log
    position ride in the envelope so Silver can order and apply
    changes correctly regardless of arrival order.
    """
    out: list[tuple[Envelope, bytes]] = []
    for ev in events:
        image = ev.get("after") if ev["op"] != "DELETE" else ev.get("before")
        key_value = (image or ev.get("before") or {}).get(business_key_field)
        env = Envelope(source_system, dataset, "DATABASE", "CDC",
                       table_name, ingestion_id,
                       message_key=str(key_value) if key_value is not None else None,
                       event_time=ev.get("event_time"),
                       cdc_operation=ev["op"],
                       cdc_position=ev.get("position"))
        payload = json.dumps({"before": ev.get("before"),
                              "after": ev.get("after")}, default=str).encode()
        out.append((env, payload))
    return out


# =====================================================================
# SECTION 3 — Bronze landing (checkpointed, reconciled, deduplicated)
# =====================================================================

BRONZE_COLUMNS = [
    "_raw_payload", "_source_system", "_dataset", "_connector_type",
    "_source_format", "_source_reference", "_kafka_topic",
    "_kafka_partition", "_kafka_offset", "_event_time",
    "_ingestion_timestamp", "_ingestion_id", "_file_checksum",
    "_cdc_operation", "_cdc_position", "_schema_version",
]


def land_bronze(broker: LocalBroker, topic: str,
                bronze_table: list[dict[str, Any]],
                checkpoint: dict[int, int],
                ) -> dict[str, Any]:
    """Consume new messages from `topic` into the Bronze table.

    Checkpoint = {partition: last consumed offset}; it advances only
    over messages actually appended. Dedupe on (topic, partition,
    offset) makes a crash-and-replay safe: an offset already in
    Bronze is counted as a duplicate, never double-landed. Payloads
    are stored as received (text decoded losslessly where possible,
    else base64-flagged bytes hex) — Bronze performs NO parsing or
    content judgement.
    """
    existing = {(r["_kafka_topic"], r["_kafka_partition"], r["_kafka_offset"])
                for r in bronze_table}
    landed, duplicates = 0, 0
    new_checkpoint = dict(checkpoint)
    for msg in broker.read(topic, after=checkpoint):
        identity = (msg.topic, msg.partition, msg.offset)
        if identity in existing:
            duplicates += 1
        else:
            env = msg.envelope
            try:
                raw = msg.payload.decode("utf-8")
            except UnicodeDecodeError:
                raw = "hex:" + msg.payload.hex()
            bronze_table.append({
                "_raw_payload": raw,
                "_source_system": env.source_system,
                "_dataset": env.dataset,
                "_connector_type": env.connector_type,
                "_source_format": env.source_format,
                "_source_reference": env.source_reference,
                "_kafka_topic": msg.topic,
                "_kafka_partition": msg.partition,
                "_kafka_offset": msg.offset,
                "_event_time": env.event_time,
                "_ingestion_timestamp": _utc_now_iso(),
                "_ingestion_id": env.ingestion_id,
                "_file_checksum": env.file_checksum,
                "_cdc_operation": env.cdc_operation,
                "_cdc_position": env.cdc_position,
                "_schema_version": env.schema_version,
            })
            existing.add(identity)
            landed += 1
        if msg.offset > new_checkpoint.get(msg.partition, -1):
            new_checkpoint[msg.partition] = msg.offset
    return {"landed": landed, "duplicates_skipped": duplicates,
            "checkpoint": new_checkpoint}


def reconcile_landing(broker: LocalBroker, topic: str,
                      bronze_table: list[dict[str, Any]]) -> dict[str, Any]:
    """Landing reconciliation (plan sections 4/6): messages on the
    topic vs rows in Bronze for that topic. A mismatch != 0 is an
    alert, never a silent condition."""
    published = broker.count(topic)
    landed = sum(1 for r in bronze_table if r["_kafka_topic"] == topic)
    return {"topic": topic, "published": published, "landed": landed,
            "mismatch": published - landed, "ok": published == landed}


# =====================================================================
# SECTION 4 — Bronze -> Silver: parsing by format
# =====================================================================

class ParseFailure(Exception):
    """A Bronze payload that cannot be parsed into a record. Caught
    by the processor and routed to quarantine with the reason."""


def parse_bronze_payload(bronze_row: dict[str, Any],
                         xml_row_element: Optional[str],
                         csv_fieldnames: Optional[list[str]],
                         schema_registry: Optional[SchemaRegistry],
                         schema_id: Optional[str],
                         declared_binary_parser: Optional[str],
                         ) -> dict[str, Any]:
    """Parse one Bronze row's payload into a record dict, by format.

    AVRO / PROTOBUF: the demo/stand-in encoding is JSON bytes; the
    registered schema's field list is enforced (unknown/missing
    fields are a parse failure naming the schema version). In
    production the adapter deserializes with the confluent
    serializers against the real registry — the contract (record
    dict out, ParseFailure on error) is identical.
    BINARY: opaque — without a declared parser the record cannot be
    built and the row is quarantined as NO_PARSER_DECLARED (it stays
    safe in Bronze until a parser is declared).
    """
    fmt = bronze_row["_source_format"].upper()
    raw = bronze_row["_raw_payload"]
    if fmt == "JSON":
        try:
            rec = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise ParseFailure(f"MALFORMED_JSON: {exc}")
        if not isinstance(rec, dict):
            raise ParseFailure("JSON payload is not an object")
        return rec
    if fmt == "CDC":
        try:
            wrapper = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise ParseFailure(f"MALFORMED_CDC: {exc}")
        image = wrapper.get("after") if bronze_row["_cdc_operation"] != "DELETE" \
            else wrapper.get("before")
        if not isinstance(image, dict):
            raise ParseFailure("CDC event has no usable row image")
        return image
    if fmt == "CSV":
        if not csv_fieldnames:
            raise ParseFailure("CSV dataset has no configured fieldnames")
        try:
            values = next(csv.reader(io.StringIO(raw)))
        except Exception as exc:
            raise ParseFailure(f"MALFORMED_CSV: {exc}")
        if len(values) != len(csv_fieldnames):
            raise ParseFailure(
                f"CSV column count {len(values)} != expected {len(csv_fieldnames)}")
        return dict(zip(csv_fieldnames, values))
    if fmt == "XML":
        try:
            element = ET.fromstring(raw)
        except ET.ParseError as exc:
            raise ParseFailure(f"MALFORMED_XML: {exc}")
        record: dict[str, Any] = dict(element.attrib)
        for child in element:
            record[child.tag] = child.text
        return record
    if fmt == "PARQUET":
        try:
            rec = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise ParseFailure(f"MALFORMED_PARQUET_ROW: {exc}")
        return rec if isinstance(rec, dict) else {"value": rec}
    if fmt in ("AVRO", "PROTOBUF"):
        if schema_registry is None or schema_id is None:
            raise ParseFailure("NO_SCHEMA_REGISTERED for registry-backed format")
        schema = schema_registry.get(schema_id)
        if schema is None:
            raise ParseFailure(f"UNKNOWN_SCHEMA: {schema_id}")
        try:
            rec = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise ParseFailure(f"MALFORMED_{fmt}: {exc}")
        missing = [f for f in schema["fields"] if f not in rec]
        if missing:
            raise ParseFailure(
                f"SCHEMA_MISMATCH v{schema['version']}: missing {missing}")
        return rec
    if fmt == "TEXT":
        return {"text": raw}
    if fmt == "BINARY":
        if not declared_binary_parser:
            raise ParseFailure("NO_PARSER_DECLARED for BINARY dataset")
        return {"binary_payload": raw, "parser": declared_binary_parser}
    raise ParseFailure(f"UNSUPPORTED_FORMAT: {fmt}")


# =====================================================================
# SECTION 5 — Schema inference / drift / policies, mappings, DQ
# (the platform's shared discipline — same semantics as the
# JSON-to-Silver engine, generalized to all formats)
# =====================================================================

def infer_value_type(value: Any) -> str:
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


def infer_record_schema(record: dict[str, Any]) -> dict[str, str]:
    return {k: infer_value_type(v) for k, v in record.items()}


def compare_schemas(old: dict[str, str], new: dict[str, str]) -> dict[str, Any]:
    """Classify drift between the Silver schema and an incoming
    record schema. Compatible: field added, long -> double widening.
    Breaking: field removed, any other type change. Evidence-free
    types (null) never create drift."""
    added = {f: t for f, t in new.items() if f not in old}
    removed = {f: t for f, t in old.items() if f not in new}
    changed: dict[str, tuple[str, str]] = {}
    compatible_changes: dict[str, tuple[str, str]] = {}
    for f in old:
        if f in new and old[f] != new[f]:
            if old[f] == "null" or new[f] == "null":
                continue
            if old[f] == "long" and new[f] == "double":
                compatible_changes[f] = (old[f], new[f])
            else:
                changed[f] = (old[f], new[f])
    return {"added": added, "removed": removed,
            "type_changed_breaking": changed,
            "type_changed_compatible": compatible_changes,
            "has_drift": bool(added or removed or changed or compatible_changes),
            "has_breaking": bool(removed or changed)}


def apply_field_mappings(record: dict[str, Any],
                         mappings: dict[str, tuple[str, str]],
                         ) -> tuple[dict[str, Any], list[str]]:
    """Apply {source_field: (silver_field, target_type)} mappings.
    Cast failures are RECORDED and the value set to None — never a
    silent coercion. Unmapped fields pass through unchanged (the
    schema policy decides what happens to them)."""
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
            failures.append(
                f"CAST_FAILURE: {src}={value!r} -> {target_type}")
            out[target] = None
    return out, failures


def run_dq_rules(record: dict[str, Any],
                 dq_rules: list[dict[str, Any]]) -> tuple[list[str], list[str]]:
    """Record-level DQ. Rule: {field, check: NOT_NULL|RANGE|REGEX|
    ALLOWED_VALUES, severity: ERROR|WARN, min, max, pattern, values}.
    Returns (errors, warnings)."""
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


# =====================================================================
# SECTION 6 — Bronze -> Silver processing (one code path for
# streaming, micro-batch, and replay)
# =====================================================================

def process_bronze_to_silver(
        bronze_rows: list[dict[str, Any]],
        silver_rows: dict[str, dict[str, Any]],
        silver_schema_state: dict[str, Any],
        quarantine: list[dict[str, Any]],
        *,
        business_key: Optional[str],
        order_field: Optional[str],
        mappings: dict[str, tuple[str, str]],
        schema_policy: str,                 # STRICT | RESCUE | EVOLVE
        dq_rules: list[dict[str, Any]],
        delete_mode: str,                   # HARD | SOFT (CDC deletes)
        run_id: str,
        xml_row_element: Optional[str] = None,
        csv_fieldnames: Optional[list[str]] = None,
        schema_registry: Optional[SchemaRegistry] = None,
        schema_id: Optional[str] = None,
        declared_binary_parser: Optional[str] = None,
        ) -> dict[str, Any]:
    """Process a defined set of Bronze rows into Silver.

    Idempotent by construction: keyed datasets MERGE on the business
    key (an incoming record replaces the stored row only when its
    order value — CDC log position, else the configured order field —
    is newer); keyless datasets dedupe on the Bronze row identity.
    A batch held by the schema gate (STRICT any-drift, or breaking
    drift under EVOLVE) leaves Silver completely untouched.
    """
    summary = {"run_id": run_id, "input_rows": len(bronze_rows),
               "published": 0, "updated": 0, "ignored_older": 0,
               "deleted": 0, "quarantined": 0, "warned": 0,
               "batch_held": False, "hold_reason": None,
               "schema_version": silver_schema_state.get("version", 1)}

    # --- Parse all rows first (failures -> quarantine) --------------
    parsed: list[tuple[dict[str, Any], dict[str, Any]]] = []
    for brow in bronze_rows:
        try:
            record = parse_bronze_payload(
                brow, xml_row_element, csv_fieldnames, schema_registry,
                schema_id, declared_binary_parser)
        except ParseFailure as exc:
            quarantine.append({
                "bronze_identity": (brow["_kafka_topic"], brow["_kafka_partition"],
                                    brow["_kafka_offset"]),
                "rule": "PARSE", "reason": str(exc),
                "raw_payload": brow["_raw_payload"], "run_id": run_id})
            summary["quarantined"] += 1
            continue
        record, cast_failures = apply_field_mappings(record, mappings)
        if cast_failures:
            quarantine.append({
                "bronze_identity": (brow["_kafka_topic"], brow["_kafka_partition"],
                                    brow["_kafka_offset"]),
                "rule": "CAST", "reason": "; ".join(cast_failures),
                "raw_payload": brow["_raw_payload"], "run_id": run_id})
            summary["quarantined"] += 1
            continue
        parsed.append((brow, record))

    # --- Schema gate -------------------------------------------------
    current_schema: dict[str, str] = silver_schema_state.get("schema", {})
    batch_schema: dict[str, str] = {}
    for _, record in parsed:
        for f, t in infer_record_schema(record).items():
            if f not in batch_schema or batch_schema[f] == "null":
                batch_schema[f] = t
    drift = compare_schemas(current_schema, batch_schema) if current_schema \
        else {"has_drift": False, "has_breaking": False,
              "added": {}, "removed": {}, "type_changed_breaking": {},
              "type_changed_compatible": {}}
    if current_schema and drift["has_drift"]:
        if schema_policy == "STRICT":
            summary["batch_held"] = True
            summary["hold_reason"] = f"STRICT policy: drift {drift}"
            return summary
        if schema_policy == "EVOLVE":
            if drift["has_breaking"]:
                summary["batch_held"] = True
                summary["hold_reason"] = f"EVOLVE policy: breaking drift {drift}"
                return summary
            merged = dict(current_schema)
            merged.update(drift["added"])
            for f, (_, new_t) in drift["type_changed_compatible"].items():
                merged[f] = new_t
            silver_schema_state["schema"] = merged
            silver_schema_state["version"] = \
                silver_schema_state.get("version", 1) + 1
            summary["schema_version"] = silver_schema_state["version"]
        # RESCUE: schema unchanged; unknown fields diverted per-record.
    if not current_schema and parsed:
        silver_schema_state["schema"] = batch_schema
        silver_schema_state.setdefault("version", 1)

    # --- Per-record: DQ, deletes, merge ------------------------------
    for brow, record in parsed:
        if schema_policy == "RESCUE" and current_schema:
            unknown = {f: record.pop(f) for f in list(record)
                       if f not in current_schema}
            if unknown:
                record["_rescued_data"] = json.dumps(unknown, default=str)
        errors, warnings = run_dq_rules(record, dq_rules)
        if warnings:
            summary["warned"] += 1
        if errors:
            quarantine.append({
                "bronze_identity": (brow["_kafka_topic"], brow["_kafka_partition"],
                                    brow["_kafka_offset"]),
                "rule": "DQ", "reason": "; ".join(errors),
                "raw_payload": brow["_raw_payload"], "run_id": run_id})
            summary["quarantined"] += 1
            continue

        lineage = {
            "_source_system": brow["_source_system"],
            "_source_reference": brow["_source_reference"],
            "_bronze_ingestion_id": brow["_ingestion_id"],
            "_kafka_topic": brow["_kafka_topic"],
            "_kafka_offset": brow["_kafka_offset"],
            "_processing_run_id": run_id,
            "_schema_version": silver_schema_state.get("version", 1),
            "_silver_load_timestamp": _utc_now_iso(),
        }
        order_value: Any = brow["_cdc_position"]
        if order_value is None and order_field:
            order_value = record.get(order_field)

        # CDC DELETE: apply to Silver, do not publish a record.
        if brow["_cdc_operation"] == "DELETE" and business_key:
            key = str(record.get(business_key))
            if key in silver_rows:
                if delete_mode == "HARD":
                    del silver_rows[key]
                else:
                    silver_rows[key]["_is_deleted"] = True
                summary["deleted"] += 1
            continue

        if business_key:
            if record.get(business_key) is None:
                quarantine.append({
                    "bronze_identity": (brow["_kafka_topic"],
                                        brow["_kafka_partition"],
                                        brow["_kafka_offset"]),
                    "rule": "MISSING_BUSINESS_KEY",
                    "reason": f"{business_key} is null",
                    "raw_payload": brow["_raw_payload"], "run_id": run_id})
                summary["quarantined"] += 1
                continue
            key = str(record[business_key])
            existing = silver_rows.get(key)
            if existing is not None:
                existing_order = existing.get("_order_value")
                if existing_order is not None and order_value is not None \
                        and order_value <= existing_order:
                    summary["ignored_older"] += 1
                    continue
                summary["updated"] += 1
            else:
                summary["published"] += 1
            row = dict(record)
            row["_order_value"] = order_value
            row.update(lineage)
            silver_rows[key] = row
        else:
            # Keyless: append-only with Bronze-identity dedupe.
            identity = (brow["_kafka_topic"], brow["_kafka_partition"],
                        brow["_kafka_offset"])
            if any(r.get("_bronze_identity") == identity
                   for r in silver_rows.values()):
                summary["ignored_older"] += 1
                continue
            row = dict(record)
            row["_bronze_identity"] = identity
            row["_order_value"] = order_value
            row.update(lineage)
            silver_rows[f"row-{len(silver_rows)}-{brow['_kafka_offset']}"] = row
            summary["published"] += 1
    return summary


# =====================================================================
# SECTION 7 — Demo mode: every connector, full flow, no live infra
# =====================================================================

DEMO_MODE = True


def _demo_parquet_bytes() -> Optional[bytes]:
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
        table = pa.table({"sku": ["SKU-1", "SKU-2"], "qty": [40, 15]})
        buf = io.BytesIO()
        pq.write_table(table, buf)
        return buf.getvalue()
    except Exception:
        return None


def run_demo() -> None:
    print("=" * 72)
    print("KAFKA INGESTION PLATFORM — DEMO")
    print("sources -> Kafka (local broker) -> Bronze -> Silver")
    print("=" * 72)
    broker = LocalBroker()
    manifest = ManifestRegistry()
    registry = SchemaRegistry()
    registry.register("sensor-reading", ["sensor_id", "temperature"], version=1)
    bronze: list[dict[str, Any]] = []
    checkpoints: dict[str, dict[int, int]] = {}
    run_registry: list[dict[str, Any]] = []

    def flow(dataset_label: str, messages: list[tuple[Envelope, bytes]],
             silver_rows: dict, schema_state: dict, quarantine: list,
             **process_kwargs) -> dict[str, Any]:
        """publish -> land -> reconcile -> process, for one dataset."""
        pub = publish_messages(broker, messages, retry_budget=3)
        topic = messages[0][0].topic_name() if messages else None
        bronze_before = len(bronze)
        land = land_bronze(broker, topic, bronze, checkpoints.setdefault(topic, {})) \
            if topic else {"landed": 0, "duplicates_skipped": 0}
        rec = reconcile_landing(broker, topic, bronze) if topic else {"ok": True}
        # Process only the rows THIS landing added — reprocessing the
        # whole topic on every batch is what replay is for, and replay
        # is an explicit operation (Section 6 docstring).
        rows = bronze[bronze_before:]
        summary = process_bronze_to_silver(
            rows, silver_rows, schema_state, quarantine,
            run_id=f"run-{dataset_label}-{uuid.uuid4().hex[:6]}",
            **process_kwargs)
        summary.update({"dataset": dataset_label, "published_to_kafka":
                        pub["published"], "dlq": pub["dlq"],
                        "landed": land["landed"], "reconciled": rec["ok"]})
        run_registry.append(summary)
        print(f"\n[{dataset_label}] kafka+{pub['published']} dlq={pub['dlq']} "
              f"bronze+{land['landed']} reconciled={rec['ok']} -> "
              f"silver published={summary['published']} updated={summary['updated']} "
              f"deleted={summary['deleted']} quarantined={summary['quarantined']} "
              f"ignored_older={summary['ignored_older']}")
        return summary

    # -- 1. FILE / JSON orders (+ malformed file, incomplete file) ---
    orders_silver: dict = {}
    orders_schema: dict = {}
    orders_q: list = []
    orders_file = json.dumps([
        {"order_id": 5001, "customer": "Asha", "amount": 120.50,
         "order_ts": "2026-11-01T10:00:00Z"},
        {"order_id": 5002, "customer": "Ravi", "amount": 75.00,
         "order_ts": "2026-11-01T11:00:00Z"}]).encode()
    bad_file = b'{"order_id": 5003, "amount": '  # truncated JSON
    result = file_connector(
        [("landing/orders_2026-11-01.json", orders_file, True),
         ("landing/orders_bad.json", bad_file, True),
         ("landing/orders_partial.json", b'{"order_id": 5004}', False)],
        source_system="shop", dataset="orders", source_format="JSON",
        connector_type="FILE", manifest=manifest, business_key_field="order_id",
        xml_row_element=None, large_file_threshold_bytes=1_000_000,
        ingestion_id="ing-file-1")
    print(f"\n[file connector] messages={len(result['messages'])} "
          f"skipped_incomplete={result['skipped_incomplete']} "
          f"(partial file held back)")
    flow("shop.orders", result["messages"], orders_silver, orders_schema,
         orders_q, business_key="order_id", order_field="order_ts",
         mappings={}, schema_policy="RESCUE",
         dq_rules=[{"field": "amount", "check": "RANGE", "min": 0,
                    "max": 100000, "severity": "ERROR"}],
         delete_mode="HARD")

    # Drift file under RESCUE: coupon_code is diverted, order lands.
    drift_file = json.dumps([
        {"order_id": 5005, "customer": "Meera", "amount": 40.0,
         "order_ts": "2026-11-02T09:00:00Z", "coupon_code": "DIWALI10"}]).encode()
    result2 = file_connector(
        [("landing/orders_2026-11-02.json", drift_file, True),
         ("landing/orders_2026-11-01.json", orders_file, True)],  # duplicate
        source_system="shop", dataset="orders", source_format="JSON",
        connector_type="FILE", manifest=manifest, business_key_field="order_id",
        xml_row_element=None, large_file_threshold_bytes=1_000_000,
        ingestion_id="ing-file-2")
    print(f"[file connector rerun] new_messages={len(result2['messages'])} "
          f"skipped_duplicate={result2['skipped_duplicate']} "
          f"(re-scan is safe)")
    flow("shop.orders-drift", result2["messages"], orders_silver,
         orders_schema, orders_q, business_key="order_id",
         order_field="order_ts", mappings={}, schema_policy="RESCUE",
         dq_rules=[], delete_mode="HARD")

    # -- 2. SFTP / XML products ---------------------------------------
    products_silver: dict = {}
    products_q: list = []
    xml_bytes = (b"<products>"
                 b"<product><sku>SKU-9</sku><price>199</price></product>"
                 b"<product><sku>SKU-10</sku><price>299</price></product>"
                 b"</products>")
    sftp_result = file_connector(
        [("sftp/products.xml", xml_bytes, True)],
        source_system="vendor", dataset="products", source_format="XML",
        connector_type="SFTP", manifest=manifest, business_key_field=None,
        xml_row_element="product", large_file_threshold_bytes=1_000_000,
        ingestion_id="ing-sftp-1")
    flow("vendor.products", sftp_result["messages"], products_silver, {},
         products_q, business_key="sku", order_field=None,
         mappings={"price": ("price", "long")}, schema_policy="EVOLVE",
         dq_rules=[], delete_mode="HARD")

    # -- 3. FILE / CSV customers --------------------------------------
    customers_silver: dict = {}
    customers_q: list = []
    csv_bytes = b"cust_id,name,age\nC1,Ananya,34\nC2,Vikram,41\n"
    csv_result = file_connector(
        [("landing/customers.csv", csv_bytes, True)],
        source_system="crm", dataset="customers", source_format="CSV",
        connector_type="FILE", manifest=manifest, business_key_field=None,
        xml_row_element=None, large_file_threshold_bytes=1_000_000,
        ingestion_id="ing-csv-1")
    flow("crm.customers", csv_result["messages"], customers_silver, {},
         customers_q, business_key="cust_id", order_field=None,
         mappings={"age": ("age", "long")}, schema_policy="EVOLVE",
         dq_rules=[], delete_mode="HARD",
         csv_fieldnames=["cust_id", "name", "age"])

    # -- 4. REST / JSON reference rates (cursor pagination) -----------
    rates_silver: dict = {}
    rates_q: list = []
    pages = [
        {"records": [{"ccy": "USD", "rate": 1.0}, {"ccy": "EUR", "rate": 0.92}],
         "next_cursor": "p2", "status": 200},
        {"records": [{"ccy": "INR", "rate": 83.2}],
         "next_cursor": None, "status": 200},
    ]
    rest_result = rest_connector(pages, source_system="fx", dataset="rates",
                                 source_format="JSON",
                                 endpoint="https://api.example.com/rates",
                                 business_key_field="ccy",
                                 ingestion_id="ing-rest-1", start_cursor=None)
    print(f"\n[rest connector] pages consumed, "
          f"final cursor={rest_result['next_cursor']} (commit after publish)")
    flow("fx.rates", rest_result["messages"], rates_silver, {}, rates_q,
         business_key="ccy", order_field=None, mappings={},
         schema_policy="EVOLVE", dq_rules=[], delete_mode="HARD")

    # -- 5. KAFKA / AVRO sensor readings (byte-for-byte bridge) -------
    sensors_silver: dict = {}
    sensors_q: list = []
    sensor_msgs = kafka_bridge(
        [("S-1", json.dumps({"sensor_id": "S-1", "temperature": 21.5}).encode(),
          {"schema_version": 1}),
         ("S-2", json.dumps({"sensor_id": "S-2", "temperature": 22.1}).encode(),
          {"schema_version": 1})],
        source_system="iot", dataset="sensors", source_format="AVRO",
        source_topic="ext.sensors", ingestion_id="ing-kafka-1")
    flow("iot.sensors", sensor_msgs, sensors_silver, {}, sensors_q,
         business_key="sensor_id", order_field=None, mappings={},
         schema_policy="EVOLVE", dq_rules=[], delete_mode="HARD",
         schema_registry=registry, schema_id="sensor-reading")

    # -- 6. DATABASE CDC accounts: snapshot, update, delete, stale ----
    accounts_silver: dict = {}
    accounts_q: list = []
    snapshot = database_snapshot(
        [{"acct_id": "A1", "balance": 500}, {"acct_id": "A2", "balance": 300}],
        source_system="corebank", dataset="accounts",
        table_name="dbo.accounts", business_key_field="acct_id",
        ingestion_id="ing-db-snap")
    flow("corebank.accounts-snapshot", snapshot, accounts_silver, {},
         accounts_q, business_key="acct_id", order_field=None, mappings={},
         schema_policy="EVOLVE", dq_rules=[], delete_mode="HARD")
    cdc_events = [
        {"op": "UPDATE", "before": {"acct_id": "A1", "balance": 500},
         "after": {"acct_id": "A1", "balance": 650}, "position": 10,
         "event_time": "2026-11-03T08:00:00Z"},
        {"op": "DELETE", "before": {"acct_id": "A2", "balance": 300},
         "after": None, "position": 11,
         "event_time": "2026-11-03T08:05:00Z"},
        {"op": "UPDATE", "before": {"acct_id": "A1", "balance": 450},
         "after": {"acct_id": "A1", "balance": 450}, "position": 9,
         "event_time": "2026-11-03T07:00:00Z"},  # stale — must be ignored
    ]
    cdc_msgs = database_cdc(cdc_events, source_system="corebank",
                            dataset="accounts", table_name="dbo.accounts",
                            business_key_field="acct_id",
                            ingestion_id="ing-db-cdc")
    flow("corebank.accounts-cdc", cdc_msgs, accounts_silver, {}, accounts_q,
         business_key="acct_id", order_field=None, mappings={},
         schema_policy="EVOLVE", dq_rules=[], delete_mode="HARD")

    # -- 7. FILE / PARQUET inventory (when pyarrow is available) ------
    parquet_bytes = _demo_parquet_bytes()
    if parquet_bytes:
        inv_silver: dict = {}
        inv_q: list = []
        pq_result = file_connector(
            [("landing/inventory.parquet", parquet_bytes, True)],
            source_system="wms", dataset="inventory", source_format="PARQUET",
            connector_type="FILE", manifest=manifest, business_key_field=None,
            xml_row_element=None, large_file_threshold_bytes=1_000_000,
            ingestion_id="ing-pq-1")
        flow("wms.inventory", pq_result["messages"], inv_silver, {}, inv_q,
             business_key="sku", order_field=None, mappings={},
             schema_policy="EVOLVE", dq_rules=[], delete_mode="HARD")
        print(f"[wms.inventory silver] {json.dumps(inv_silver, default=str)}")

    # -- Final state ---------------------------------------------------
    print("\n--- FINAL SILVER STATE ---")
    print("shop.orders:", json.dumps(
        {k: {f: v for f, v in r.items() if not f.startswith('_')}
         for k, r in orders_silver.items()}, default=str))
    print("corebank.accounts:", json.dumps(
        {k: {f: v for f, v in r.items() if not f.startswith('_')}
         for k, r in accounts_silver.items()}, default=str),
        "(A1 updated to 650, stale update ignored, A2 deleted)")
    print("\n--- QUARANTINE ---")
    for q in orders_q:
        print(f"  orders: {q['rule']} — {q['reason']}")
    print(f"\nBronze rows total: {len(bronze)} | "
          f"Run registry entries: {len(run_registry)} | "
          f"Topics: {broker.topics()}")
    print("Demo complete.")


# =====================================================================
# SECTION 8 — Production adapters (thin; NOT live-tested here)
# Real Kafka cluster / Spark / Delta wiring. The pure cores above are
# what runs in demo and tests; these adapters swap the local broker
# and in-memory tables for production infrastructure.
# =====================================================================

def kafka_python_producer_config(bootstrap_servers: str) -> dict[str, Any]:
    """Producer settings per the plan: acknowledged, idempotent —
    no message loss, no producer duplicates on retry. Credentials
    come from the environment / Key Vault, never from code."""
    return {"bootstrap_servers": bootstrap_servers,
            "acks": "all", "enable_idempotence": True,
            "retries": 5, "value_serializer": lambda b: b}


def spark_bronze_sink(spark, kafka_bootstrap_servers: str, topic: str,
                      bronze_delta_path: str, checkpoint_path: str):
    """Spark Structured Streaming: Kafka topic -> Bronze Delta table,
    checkpointed (offsets commit only after the Delta append commits).
    NOT live-tested (no JVM on this machine)."""
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", kafka_bootstrap_servers)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .load()
            .writeStream.format("delta")
            .outputMode("append")
            .option("checkpointLocation", checkpoint_path)
            .start(bronze_delta_path))


def delta_merge_sql(silver_table: str, staging_view: str,
                    business_key: str, order_column: str) -> str:
    """Delta MERGE for keyed Silver publish: update only when the
    incoming row is newer; insert when unmatched. CDC deletes run as
    a separate DELETE/UPDATE pass driven by _cdc_operation."""
    return f"""
MERGE INTO {silver_table} AS target
USING {staging_view} AS source
ON target.{business_key} = source.{business_key}
WHEN MATCHED AND source.{order_column} > target.{order_column}
  THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""".strip()


# =====================================================================
# SECTION 9 — Configuration + entry point
# =====================================================================

CONFIG: dict[str, Any] = {
    # Dataset onboarding is configuration (metadata store in
    # production). Each entry names everything a dataset needs; the
    # code never changes when a dataset is added.
    "datasets": [
        {"source_system": "shop", "dataset": "orders",
         "connector_type": "FILE", "source_format": "JSON",
         "business_key": "order_id", "order_field": "order_ts",
         "schema_policy": "RESCUE", "delete_mode": "HARD"},
        {"source_system": "corebank", "dataset": "accounts",
         "connector_type": "DATABASE", "source_format": "CDC",
         "business_key": "acct_id", "order_field": None,
         "schema_policy": "EVOLVE", "delete_mode": "HARD"},
    ],
    "kafka": {"bootstrap_servers_env": "KAFKA_BOOTSTRAP_SERVERS",
              "retry_budget": 3, "partitions_per_topic": 3},
    "storage": {"bronze_container": "bronze", "silver_container": "silver",
                "quarantine_container": "quarantine",
                "large_file_threshold_bytes": 50_000_000},
}


def main() -> None:
    if DEMO_MODE:
        run_demo()
        return
    print("Production mode: wire the connectors to the metadata store, "
          "the producer/consumer adapters in Section 8, and the "
          "Bronze/Silver Delta paths from CONFIG['storage']. "
          "Set DEMO_MODE = False only inside a deployed job.")


if __name__ == "__main__":
    main()
