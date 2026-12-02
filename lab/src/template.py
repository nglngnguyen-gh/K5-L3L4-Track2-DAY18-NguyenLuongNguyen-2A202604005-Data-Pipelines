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
import time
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
    # TODO 1: Implement Milestone 1 using SourceDatabase:
    # 1. Load seed shipments from seed_path (default: RAW_DATA_DIR / "logix_shipments_seed.json")
    # 2. Create replication slot "logix_m1_slot" at start_lsn=0
    # 3. Insert all seed shipments
    # 4. Update hop_shipment_id: IN_TRANSIT -> DELIVERY_FAILED -> COD_COLLECTED
    # 5. Hard-delete delete_shipment_id
    # 6. Compare extract_nightly_batch() vs. read_cdc_events("logix_m1_slot", include_tombstones=True)
    # 1. Load seed shipments
    path = Path(seed_path) if seed_path is not None else RAW_DATA_DIR / "logix_shipments_seed.json"
    seed: List[Dict[str, Any]] = json.loads(path.read_text(encoding="utf-8"))

    # 2. Create the slot BEFORE any write so CDC captures everything from LSN 0
    db = SourceDatabase()
    slot_name = "logix_m1_slot"
    db.create_replication_slot(slot_name, start_lsn=0)

    # 3. Insert all seed shipments
    for shipment in seed:
        db.insert_shipment(shipment)

    # 4. Walk hop_shipment_id through intermediate states (monotonic timestamps after seed)
    ts = max(int(s["updated_at_ms"]) for s in seed)
    for status in ("IN_TRANSIT", "DELIVERY_FAILED", "COD_COLLECTED"):
        ts += 60_000
        db.update_shipment_status(hop_shipment_id, status, ts)

    # 5. Hard-delete delete_shipment_id
    ts += 60_000
    db.hard_delete_shipment(delete_shipment_id, ts)

    # 6a. Nightly batch: only sees the final table state
    batch_rows = db.extract_nightly_batch()
    batch_shipment_ids = [row["shipment_id"] for row in batch_rows]
    batch_saw_delete = delete_shipment_id in batch_shipment_ids
    batch_saw_intermediate_failed = any(row["status"] == "DELIVERY_FAILED" for row in batch_rows)

    # 6b. Log-based CDC: every change + delete envelope + tombstone
    events = db.read_cdc_events(slot_name, include_tombstones=True)

    cdc_delete_events: List[Dict[str, Any]] = []
    tombstone_events: List[Dict[str, Any]] = []
    cdc_hop_statuses: List[str] = []
    for ev in events:
        value = ev["value"]
        # Tombstone has value=None -> handle BEFORE touching the payload
        if value is None:
            if ev["key"] == delete_shipment_id:
                tombstone_events.append(ev)
            continue
        if ev["key"] == delete_shipment_id and value["op"] == "d":
            cdc_delete_events.append(ev)
        if ev["key"] == hop_shipment_id and value["after"] is not None:
            cdc_hop_statuses.append(value["after"]["status"])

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
    # TODO 2: Replace placeholder with atomic transaction implementation.
    # updated_at_ms is optional: default to "now" and use the same ts for both rows
    order = dict(order)
    order.setdefault("updated_at_ms", int(time.time() * 1000))
    outbox_record = {
        "id": event_id,
        "aggregatetype": "Shipment",
        "aggregateid": order["shipment_id"],
        "type": event_type,
        "payload": json.dumps(order, sort_keys=True),
        "created_at_ms": int(order["updated_at_ms"]),
    }
    # One outer transaction: insert_shipment / insert_outbox_event detect the open
    # transaction (db._in_tx) and join it instead of committing on their own.
    # Any exception inside the block -> ROLLBACK of BOTH writes (no dual-write gap).
    with db.transaction():
        db.insert_shipment(order)
        if fail_after_order:
            raise RuntimeError(
                f"Injected failure after writing order {order['shipment_id']} "
                "and before writing its outbox event"
            )
        db.insert_outbox_event(outbox_record)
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
    # TODO 3: Replace placeholder with broker.produce(...) call using Outbox Event Router rules.
    topic = f"{topic_prefix}.outbox.event.{outbox_record['aggregatetype']}"
    # Key = aggregateid -> same shipment always hashes to the same partition (ordering)
    key = str(outbox_record["aggregateid"])
    payload = outbox_record["payload"]
    value = json.loads(payload) if isinstance(payload, (str, bytes)) else payload
    headers = {
        "event_id": str(outbox_record["id"]),
        "event_type": str(outbox_record["type"]),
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
    # TODO 4: Replace placeholder with at-least-once consumer loop.
    messages = broker.poll_ordered_by_lsn(topic, group_id)
    next_offsets: Dict[int, int] = {}  # partition -> next offset to commit
    processed_count = 0

    for msg in messages:
        value = msg.value
        # 1. Tombstone (value=None): nothing to apply, but it still counts as consumed
        if value is not None:
            op = value.get("op")
            lsn = int(value["lsn"])
            if op in ("c", "u", "r"):
                after = value["after"]
                row = (
                    after["shipment_id"],
                    after["depot_id"],
                    int(after["cod_amount_vnd"]),
                    after["status"],
                    lsn,
                )
                if sink.mode == "merge":
                    sink.upsert_shipment(*row)  # 2. idempotent upsert, LSN-guarded
                else:
                    sink.append_shipment(*row)  # 3. blind INSERT -> duplicates on replay
            elif op == "d" and sink.mode == "merge":
                before = value.get("before") or {}
                sink.delete_shipment(before.get("shipment_id", msg.key), lsn)
            # op == 'd' on append sink: ignored (append-only cannot delete)

        processed_count += 1
        next_offsets[msg.partition] = max(next_offsets.get(msg.partition, 0), msg.offset + 1)

        # 4. Crash AFTER the sink write but BEFORE any offset commit -> at-least-once replay
        if crash_after_n is not None and processed_count == crash_after_n:
            raise SimulatedCrashError(
                f"Consumer crashed after {processed_count} messages before committing offsets"
            )

    # 5. Batch finished: commit next offset for every touched partition
    for partition, next_offset in next_offsets.items():
        broker.commit_offset(topic, group_id, partition, next_offset)
    return processed_count


def _load_cdc_events(events_path: Optional[Path] = None) -> List[Dict[str, Any]]:
    path = Path(events_path) if events_path is not None else RAW_DATA_DIR / "logix_cod_events.jsonl"
    events: List[Dict[str, Any]] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line:
            events.append(json.loads(line))
    return events


def _run_sink_scenario(
    events: List[Dict[str, Any]],
    mode: str,
    crash_after_n: Optional[int],
    run_name: str,
) -> CodSinkTable:
    """One isolated run: fresh broker + topic + sink, optional crash, then replay."""
    broker = LocalKafkaBroker()
    topic = "logix.cdc.cod_shipments"
    group_id = f"cod-settlement-{run_name}"
    broker.create_topic(topic, num_partitions=3)
    for ev in events:
        broker.produce(topic, key=ev["key"], value=ev["value"])

    sink = CodSinkTable(mode=mode)
    if crash_after_n is not None:
        try:
            consume_batch_with_sink(broker, topic, group_id, sink, crash_after_n=crash_after_n)
        except SimulatedCrashError:
            pass  # offsets were NOT committed -> the restart replays from the old offsets
    # Restart (or normal run): consume everything still uncommitted
    consume_batch_with_sink(broker, topic, group_id, sink)
    return sink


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
    # TODO 5: Implement Golden Run vs. Merge Crash-Replay vs. Append Crash-Replay.
    events = _load_cdc_events(events_path)

    # Four controlled runs: {merge, append} x {no crash, crash+replay}
    golden = _run_sink_scenario(events, "merge", None, "golden")
    merge = _run_sink_scenario(events, "merge", crash_after_n, "merge-replay")
    append_baseline = _run_sink_scenario(events, "append", None, "append-baseline")
    append = _run_sink_scenario(events, "append", crash_after_n, "append-replay")

    golden_count, golden_total, golden_sha = (
        golden.row_count(), golden.total_cod_vnd(), golden.sha256_checksum()
    )
    merge_count, merge_total, merge_sha = (
        merge.row_count(), merge.total_cod_vnd(), merge.sha256_checksum()
    )
    base_count, base_total, base_sha = (
        append_baseline.row_count(), append_baseline.total_cod_vnd(), append_baseline.sha256_checksum()
    )
    append_count, append_total, append_sha = (
        append.row_count(), append.total_cod_vnd(), append.sha256_checksum()
    )

    return {
        "golden_count": golden_count,
        "golden_total_cod_vnd": golden_total,
        "golden_sha256": golden_sha,
        "merge_count": merge_count,
        "merge_total_cod_vnd": merge_total,
        "merge_sha256": merge_sha,
        "merge_matches_golden": (
            merge_count == golden_count
            and merge_total == golden_total
            and merge_sha == golden_sha
        ),
        "append_count": append_count,
        "append_total_cod_vnd": append_total,
        "append_sha256": append_sha,
        "append_corrupted": (
            append_count != golden_count
            or append_total != golden_total
            or append_sha != golden_sha
        ),
        "append_baseline_count": base_count,
        "append_baseline_total_cod_vnd": base_total,
        "append_baseline_sha256": base_sha,
        "replay_extra_rows": append_count - base_count,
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
    # TODO 6: Replace placeholder with Slot Hygiene drill implementation.
    slot_name = "logix_cod_slot"

    # 1. Source DB + slot at LSN 0
    db = SourceDatabase()
    db.create_replication_slot(slot_name, start_lsn=0)

    # 2. Connector stops (slot kept -> still pins WAL) while the cluster keeps writing
    db.pause_connector(slot_name)
    db.write_noise_events(noise_writes)

    # 3. Lag grows because confirmed_flush_lsn cannot advance -> alert
    lag_while_paused_bytes = db.get_slot_lag_bytes(slot_name)
    alert_triggered = lag_while_paused_bytes > wal_alert_threshold_bytes
    retained_wal_while_paused_bytes = db.total_retained_wal_bytes()

    # 4. Recovery A: connector back + heartbeat advances confirmed_flush_lsn past non-CDC WAL
    db.resume_connector(slot_name)
    db.emit_heartbeat(slot_name)
    lag_after_heartbeat_bytes = db.get_slot_lag_bytes(slot_name)

    # 5. Recovery B (connector retired for good): drop slot, then reclaim unpinned WAL
    db.drop_replication_slot(slot_name)
    db.reclaim_wal()
    retained_wal_after_drop_bytes = db.total_retained_wal_bytes()

    return {
        "lag_while_paused_bytes": lag_while_paused_bytes,
        "alert_triggered": alert_triggered,
        "retained_wal_while_paused_bytes": retained_wal_while_paused_bytes,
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
    # TODO 7: Implement BACKWARD compatibility check.
    latest = registry.get_latest_schema(subject)

    # First schema for this subject: nothing to compare against
    if latest is None:
        version = registry.register_raw(subject, candidate_schema)
        return {
            "compatible": True,
            "registered_version": version,
            "breaking_fields": [],
            "reasons": [f"No previous schema for '{subject}'; registered as baseline v{version}"],
        }

    old_fields = {f["name"]: f for f in latest.get("fields", [])}
    breaking_fields: List[str] = []
    reasons: List[str] = []

    for field in candidate_schema.get("fields", []):
        name = field["name"]
        old = old_fields.get(name)
        if old is None:
            # New field: a new reader must be able to fill it when reading OLD data
            has_default = "default" in field
            if field.get("required", False) and not has_default:
                breaking_fields.append(name)
                reasons.append(
                    f"Field '{name}' is new, required and has no default: "
                    "old records cannot be read by the new schema"
                )
            elif not has_default:
                breaking_fields.append(name)
                reasons.append(
                    f"Field '{name}' is new and has no default: "
                    "old records have no value for it"
                )
        elif field.get("type") != old.get("type"):
            breaking_fields.append(name)
            reasons.append(
                f"Field '{name}' changed type from '{old.get('type')}' to '{field.get('type')}'"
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
        "reasons": [f"BACKWARD compatible with v{len(registry.get_all_versions(subject)) - 1}; registered v{version}"],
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
