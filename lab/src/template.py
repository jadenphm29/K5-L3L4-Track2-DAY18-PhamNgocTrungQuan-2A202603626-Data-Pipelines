"""LAB 18 Starter Template — Day 18: Data Pipelines (LogiX-VN Zero-Key Edition).

Complete the 7 numbered TODO functions across the 5 Core Milestones:
- Milestone 1 (Core): run_delete_visibility_drill
- Milestone 2 (Core): write_order_and_outbox_atomic, route_outbox_event
- Milestone 3 (Core — Primary Grading Proof): consume_batch_with_sink, run_crash_and_replay_proof
- Milestone 4 (Core): run_slot_hygiene_drill
- Milestone 5 (Core): check_schema_evolution_backward

Run smoke test anytime:
    python lab/src/template.py
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List, Optional

from pipeline_engine import (
    CodSinkTable,
    KafkaMessage,
    LocalKafkaBroker,
    LocalSchemaRegistry,
    SimulatedCrashError,
    SourceDatabase,
)

RAW_DATA_DIR = Path(__file__).resolve().parent.parent / "raw-data"


# =============================================================================
# MILESTONE 1 (Core · 15m): Delete Visibility — Batch vs. Log-Based CDC
# =============================================================================
def run_delete_visibility_drill(
    seed_path: Optional[Path] = None,
    delete_shipment_id: str = "LX-DEL-001",
    hop_shipment_id: str = "LX-HOP-001",
) -> Dict[str, Any]:
    """TODO 1: Demonstrate that nightly batch misses hard-delete & intermediate states,
    while log-based CDC emits intermediate updates, delete event (op='d'), and tombstone (value=None).

    Expected return keys:
        - batch_shipment_ids: List[str]
        - batch_saw_delete: bool  (should be False)
        - batch_saw_intermediate_failed: bool  (should be False)
        - cdc_delete_events: List[Dict[str, Any]]  (events with op == 'd' for delete_shipment_id)
        - tombstone_events: List[Dict[str, Any]]  (events with key == delete_shipment_id and value is None)
        - cdc_hop_statuses: List[str]  (ordered statuses captured in WAL for hop_shipment_id)
    """
    path = seed_path or (RAW_DATA_DIR / "logix_shipments_seed.json")
    seeds = json.loads(path.read_text(encoding="utf-8"))

    db = SourceDatabase()
    slot_name = "logix_m1_slot"
    db.create_replication_slot(slot_name, start_lsn=0)

    max_ts = 0
    for shipment in seeds:
        db.insert_shipment(shipment)
        max_ts = max(max_ts, int(shipment.get("updated_at_ms", 0)))

    db.update_shipment_status(hop_shipment_id, "IN_TRANSIT", max_ts + 1000)
    db.update_shipment_status(hop_shipment_id, "DELIVERY_FAILED", max_ts + 2000)
    db.update_shipment_status(hop_shipment_id, "COD_COLLECTED", max_ts + 3000)
    db.hard_delete_shipment(delete_shipment_id, max_ts + 4000)

    batch_rows = db.extract_nightly_batch()
    batch_shipment_ids = [r["shipment_id"] for r in batch_rows]
    batch_saw_delete = delete_shipment_id in batch_shipment_ids
    batch_saw_intermediate_failed = any(
        r["shipment_id"] == hop_shipment_id and r["status"] == "DELIVERY_FAILED"
        for r in batch_rows
    )

    cdc_events = db.read_cdc_events(slot_name, include_tombstones=True)
    cdc_delete_events = [
        e
        for e in cdc_events
        if e["key"] == delete_shipment_id
        and e["value"] is not None
        and e["value"]["op"] == "d"
    ]
    tombstone_events = [
        e
        for e in cdc_events
        if e["key"] == delete_shipment_id and e["value"] is None
    ]
    cdc_hop_statuses = [
        e["value"]["after"]["status"]
        for e in cdc_events
        if e["key"] == hop_shipment_id
        and e["value"] is not None
        and e["value"].get("after") is not None
    ]

    return {
        "batch_shipment_ids": batch_shipment_ids,
        "batch_saw_delete": batch_saw_delete,
        "batch_saw_intermediate_failed": batch_saw_intermediate_failed,
        "cdc_delete_events": cdc_delete_events,
        "tombstone_events": tombstone_events,
        "cdc_hop_statuses": cdc_hop_statuses,
    }


# =============================================================================
# MILESTONE 2 (Core · 20m): Transactional Outbox & Keyed Routing
# =============================================================================
def write_order_and_outbox_atomic(
    db: SourceDatabase,
    order: Dict[str, Any],
    event_id: str,
    event_type: str = "ShipmentCreated",
    fail_after_order: bool = False,
) -> bool:
    """TODO 2: Insert order into `cod_shipments` and outbox record into `outbox_events`
    inside ONE atomic SQLite transaction (`with db.transaction():`).

    If `fail_after_order=True`, raise RuntimeError AFTER inserting the order and BEFORE
    inserting the outbox record so the transaction rolls back BOTH writes.
    Return True on commit.
    """
    with db.transaction():
        db.insert_shipment(order)
        if fail_after_order:
            raise RuntimeError("Simulated failure after inserting order")
        db.insert_outbox_event(
            {
                "id": event_id,
                "aggregatetype": "Shipment",
                "aggregateid": order["shipment_id"],
                "type": event_type,
                "payload": order,
                "created_at_ms": order.get("updated_at_ms", 0),
            }
        )
    return True


def route_outbox_event(
    broker: LocalKafkaBroker,
    outbox_record: Dict[str, Any],
    topic_prefix: str = "logix",
) -> KafkaMessage:
    """TODO 3: Simulate Debezium Outbox Event Router SMT.

    Routing rules:
        - Destination topic: f"{topic_prefix}.outbox.event.{outbox_record['aggregatetype']}"
        - Kafka message key: outbox_record["aggregateid"] (guarantees per-shipment partition ordering)
        - Kafka message value: parsed JSON dict from outbox_record["payload"]
        - Headers: {"event_id": outbox_record["id"], "event_type": outbox_record["type"]}
    """
    topic = f"{topic_prefix}.outbox.event.{outbox_record['aggregatetype']}"
    key = outbox_record["aggregateid"]
    raw_payload = outbox_record["payload"]
    value = json.loads(raw_payload) if isinstance(raw_payload, str) else raw_payload
    headers = {
        "event_id": outbox_record["id"],
        "event_type": outbox_record["type"],
    }
    return broker.produce(topic, key=key, value=value, headers=headers)


# =============================================================================
# MILESTONE 3 (Core · 30m — Primary Grading Proof): Crash-and-Replay Proof
# =============================================================================
def consume_batch_with_sink(
    broker: LocalKafkaBroker,
    topic: str,
    group_id: str,
    sink: CodSinkTable,
    crash_after_n: Optional[int] = None,
) -> int:
    """TODO 4: Consume uncommitted messages from `broker` (in LSN order via `poll_ordered_by_lsn`)
    and apply them to `sink` using at-least-once semantics (write sink BEFORE committing offset).

    Requirements:
        1. Safely skip tombstone records (`msg.value is None`).
        2. For sink.mode == 'merge':
           - op in ('c', 'u', 'r'): call sink.upsert_shipment(...) using `after` fields + `lsn`
           - op == 'd': call sink.delete_shipment(shipment_id, lsn)
        3. For sink.mode == 'append':
           - op in ('c', 'u', 'r'): call sink.append_shipment(...) using `after` fields + `lsn`
           - op == 'd': ignore (append-only sink cannot delete existing rows)
        4. If `crash_after_n` is set and processed_count == crash_after_n:
           raise SimulatedCrashError(...) BEFORE committing offsets!
        5. After the batch completes without crashing, commit the next offset (`msg.offset + 1`)
           for every touched partition.
        6. Return number of processed messages.
    """
    messages = broker.poll_ordered_by_lsn(topic, group_id)
    processed_count = 0
    partition_last_offset: Dict[int, int] = {}

    for msg in messages:
        if msg.value is not None:
            val = msg.value
            op = val["op"]
            lsn = int(val["lsn"])
            if sink.mode == "merge":
                if op in ("c", "u", "r"):
                    after = val["after"]
                    sink.upsert_shipment(
                        after["shipment_id"],
                        after["depot_id"],
                        after["cod_amount_vnd"],
                        after["status"],
                        lsn,
                    )
                elif op == "d":
                    before = val.get("before") or {}
                    shipment_id = before.get("shipment_id") or msg.key
                    sink.delete_shipment(shipment_id, lsn)
            elif sink.mode == "append":
                if op in ("c", "u", "r"):
                    after = val["after"]
                    sink.append_shipment(
                        after["shipment_id"],
                        after["depot_id"],
                        after["cod_amount_vnd"],
                        after["status"],
                        lsn,
                    )

        processed_count += 1
        partition_last_offset[msg.partition] = max(
            partition_last_offset.get(msg.partition, -1), msg.offset
        )
        if crash_after_n is not None and processed_count == crash_after_n:
            raise SimulatedCrashError(
                f"Simulated consumer crash after {processed_count} messages"
            )

    for part, last_off in partition_last_offset.items():
        broker.commit_offset(topic, group_id, part, last_off + 1)

    return processed_count


def run_crash_and_replay_proof(
    events_path: Optional[Path] = None,
    crash_after_n: int = 4,
) -> Dict[str, Any]:
    """TODO 5: Run the primary LAB 18 grading proof on `raw-data/logix_cod_events.jsonl`:
    1. Golden Run (Merge Sink, no crash) -> golden_count, golden_total_cod_vnd, golden_sha256
    2. Crash-and-Replay on Merge Sink (crash after `crash_after_n` msgs before offset commit,
       catch SimulatedCrashError, then replay from prior uncommitted offsets) -> merge_* metrics
    3. Append WITHOUT crash -> append_baseline_* control metrics
    4. Crash-and-Replay on Append Sink -> append_* metrics and replay_extra_rows

    Expected return keys:
        - golden_count: int
        - golden_total_cod_vnd: int
        - golden_sha256: str
        - merge_count: int
        - merge_total_cod_vnd: int
        - merge_sha256: str
        - merge_matches_golden: bool
        - append_count: int
        - append_total_cod_vnd: int
        - append_sha256: str
        - append_corrupted: bool
        - append_baseline_count: int (same append workload, no crash)
        - append_baseline_total_cod_vnd: int
        - append_baseline_sha256: str
        - replay_extra_rows: int (append_count - append_baseline_count)
    """
    path = events_path or (RAW_DATA_DIR / "logix_cod_events.jsonl")
    events = [
        json.loads(line)
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    topic = "logix.public.cod_shipments"

    def _run_workload(mode: str, group_id: str, crash_n: Optional[int]) -> CodSinkTable:
        broker = LocalKafkaBroker()
        broker.create_topic(topic, num_partitions=6)
        for evt in events:
            broker.produce(topic, key=evt["key"], value=evt["value"])
        sink = CodSinkTable(mode=mode)
        if crash_n is not None:
            try:
                consume_batch_with_sink(
                    broker, topic, group_id, sink, crash_after_n=crash_n
                )
            except SimulatedCrashError:
                pass
        consume_batch_with_sink(broker, topic, group_id, sink, crash_after_n=None)
        return sink

    golden_sink = _run_workload("merge", "golden-grp", None)
    golden_count = golden_sink.row_count()
    golden_total_cod_vnd = golden_sink.total_cod_vnd()
    golden_sha256 = golden_sink.sha256_checksum()

    merge_sink = _run_workload("merge", "merge-replay-grp", crash_after_n)
    merge_count = merge_sink.row_count()
    merge_total_cod_vnd = merge_sink.total_cod_vnd()
    merge_sha256 = merge_sink.sha256_checksum()
    merge_matches_golden = (
        merge_count == golden_count
        and merge_total_cod_vnd == golden_total_cod_vnd
        and merge_sha256 == golden_sha256
    )

    append_base_sink = _run_workload("append", "append-baseline-grp", None)
    append_baseline_count = append_base_sink.row_count()
    append_baseline_total_cod_vnd = append_base_sink.total_cod_vnd()
    append_baseline_sha256 = append_base_sink.sha256_checksum()

    append_sink = _run_workload("append", "append-replay-grp", crash_after_n)
    append_count = append_sink.row_count()
    append_total_cod_vnd = append_sink.total_cod_vnd()
    append_sha256 = append_sink.sha256_checksum()
    append_corrupted = (
        append_count != golden_count
        or append_total_cod_vnd != golden_total_cod_vnd
        or append_sha256 != golden_sha256
    )

    return {
        "golden_count": golden_count,
        "golden_total_cod_vnd": golden_total_cod_vnd,
        "golden_sha256": golden_sha256,
        "merge_count": merge_count,
        "merge_total_cod_vnd": merge_total_cod_vnd,
        "merge_sha256": merge_sha256,
        "merge_matches_golden": merge_matches_golden,
        "append_count": append_count,
        "append_total_cod_vnd": append_total_cod_vnd,
        "append_sha256": append_sha256,
        "append_corrupted": append_corrupted,
        "append_baseline_count": append_baseline_count,
        "append_baseline_total_cod_vnd": append_baseline_total_cod_vnd,
        "append_baseline_sha256": append_baseline_sha256,
        "replay_extra_rows": append_count - append_baseline_count,
    }


# =============================================================================
# MILESTONE 4 (Core · 15m): Replication Slot Hygiene Drill
# =============================================================================
def run_slot_hygiene_drill(
    wal_alert_threshold_bytes: int = 32768,
    noise_writes: int = 12,
) -> Dict[str, Any]:
    """TODO 6: Simulate stopped connector -> WAL retention alert -> recovery via heartbeat & drop slot.

    Steps:
        1. Create SourceDatabase and replication slot "logix_cod_slot" at LSN 0.
        2. Pause connector (`pause_connector`), then generate non-CDC WAL load (`write_noise_events`).
        3. Measure `lag_while_paused_bytes` and check `alert_triggered = lag_while_paused_bytes > wal_alert_threshold_bytes`.
        4. Recovery A (Heartbeat): `resume_connector` -> `emit_heartbeat` -> measure `lag_after_heartbeat_bytes`.
        5. Recovery B (Long-term stop): `drop_replication_slot` -> `reclaim_wal` -> measure `retained_wal_after_drop_bytes`.
    """
    db = SourceDatabase()
    slot_name = "logix_cod_slot"
    db.create_replication_slot(slot_name, start_lsn=0)

    db.pause_connector(slot_name)
    db.write_noise_events(noise_writes)
    lag_while_paused_bytes = db.get_slot_lag_bytes(slot_name)
    alert_triggered = lag_while_paused_bytes > wal_alert_threshold_bytes

    db.resume_connector(slot_name)
    db.emit_heartbeat(slot_name)
    lag_after_heartbeat_bytes = db.get_slot_lag_bytes(slot_name)

    db.drop_replication_slot(slot_name)
    db.reclaim_wal()
    retained_wal_after_drop_bytes = db.total_retained_wal_bytes()

    return {
        "lag_while_paused_bytes": lag_while_paused_bytes,
        "alert_triggered": alert_triggered,
        "lag_after_heartbeat_bytes": lag_after_heartbeat_bytes,
        "retained_wal_after_drop_bytes": retained_wal_after_drop_bytes,
    }


# =============================================================================
# MILESTONE 5 (Core · 15m): Schema Evolution Compatibility Check (BACKWARD)
# =============================================================================
def check_schema_evolution_backward(
    registry: LocalSchemaRegistry,
    subject: str,
    candidate_schema: Dict[str, Any],
) -> Dict[str, Any]:
    """TODO 7: Validate `candidate_schema` against the latest registered schema under BACKWARD compatibility.

    BACKWARD rules (new consumer reading old producer data):
        - If no previous schema exists for `subject`: compatible=True, register and return.
        - Adding a new field WITH a `"default"` key (or `required=False` with default): ALLOWED.
        - Adding a new field WITHOUT `"default"` when `required=True`: BREAKING (reject).
        - Changing an existing field's `"type"`: BREAKING (reject).
        - If compatible, register via `registry.register_raw(subject, candidate_schema)`.

    Expected return keys:
        - compatible: bool
        - registered_version: Optional[int]
        - breaking_fields: List[str]
        - reasons: List[str]
    """
    latest = registry.get_latest_schema(subject)
    if latest is None:
        version = registry.register_raw(subject, candidate_schema)
        return {
            "compatible": True,
            "registered_version": version,
            "breaking_fields": [],
            "reasons": [],
        }

    old_fields = {f["name"]: f for f in latest.get("fields", [])}
    breaking_fields: List[str] = []
    reasons: List[str] = []

    for field in candidate_schema.get("fields", []):
        name = field["name"]
        if name not in old_fields:
            if field.get("required", False) and "default" not in field:
                breaking_fields.append(name)
                reasons.append(f"New required field '{name}' missing default value")
        else:
            old_type = old_fields[name].get("type")
            new_type = field.get("type")
            if new_type != old_type:
                breaking_fields.append(name)
                reasons.append(
                    f"Field '{name}' changed type from '{old_type}' to '{new_type}'"
                )

    if breaking_fields:
        return {
            "compatible": False,
            "registered_version": None,
            "breaking_fields": breaking_fields,
            "reasons": reasons,
        }

    version = registry.register_raw(subject, candidate_schema)
    return {
        "compatible": True,
        "registered_version": version,
        "breaking_fields": [],
        "reasons": [],
    }


def main() -> None:
    """Smoke runner so the starter executes cleanly out of the box (Gate G7)."""
    print("=== LAB 18 Smoke Run (Starter Template) ===")
    m1 = run_delete_visibility_drill()
    print(f"[M1 Delete Visibility]  batch_saw_delete={m1['batch_saw_delete']} | tombstones={len(m1['tombstone_events'])}")

    db = SourceDatabase()
    m2_ok = write_order_and_outbox_atomic(
        db,
        {"shipment_id": "LX-SMOKE-1", "depot_id": "HN-CG", "cod_amount_vnd": 100000, "status": "CREATED"},
        event_id="evt-smoke-1",
    )
    print(f"[M2 Outbox Atomic]      committed={m2_ok}")

    m3 = run_crash_and_replay_proof()
    print(
        f"[M3 Crash & Replay]     merge_matches_golden={m3['merge_matches_golden']} "
        f"| append_corrupted={m3['append_corrupted']}"
    )

    m4 = run_slot_hygiene_drill()
    print(
        f"[M4 Slot Hygiene]       alert_triggered={m4['alert_triggered']} "
        f"| lag_after_hb={m4['lag_after_heartbeat_bytes']}"
    )

    schema_file = RAW_DATA_DIR / "schema_versions.json"
    if schema_file.exists():
        schemas = json.loads(schema_file.read_text(encoding="utf-8"))
        reg = LocalSchemaRegistry(compatibility="BACKWARD")
        r1 = check_schema_evolution_backward(reg, schemas["subject"], schemas["v1_baseline"])
        print(f"[M5 Schema BACKWARD]    v1_compatible={r1['compatible']}")
    print("Starter template ran cleanly without crashing. Now complete TODO 1-7!")


if __name__ == "__main__":
    main()
