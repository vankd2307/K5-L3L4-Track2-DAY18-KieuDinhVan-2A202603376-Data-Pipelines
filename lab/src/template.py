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
    # 1) Đọc danh sách 10 đơn hàng mẫu từ file JSON
    if seed_path is None:
        seed_path = RAW_DATA_DIR / "logix_shipments_seed.json"
    seed_rows = json.loads(Path(seed_path).read_text(encoding="utf-8"))

    # 2) Tạo database giả lập + đặt "bookmark" (replication slot) TRƯỚC khi ghi dữ liệu
    db = SourceDatabase()
    db.create_replication_slot("logix_m1_slot", start_lsn=0)

    # 3) Nạp 10 đơn hàng vào database
    for row in seed_rows:
        db.insert_shipment(row)

    # 4) Đơn LX-HOP-001 đổi trạng thái 3 lần (số dài là thời điểm, đơn vị mili-giây)
    db.update_shipment_status(hop_shipment_id, "IN_TRANSIT", 1764661000000)
    db.update_shipment_status(hop_shipment_id, "DELIVERY_FAILED", 1764662000000)
    db.update_shipment_status(hop_shipment_id, "COD_COLLECTED", 1764663000000)

    # 5) Xóa cứng đơn LX-DEL-001
    db.hard_delete_shipment(delete_shipment_id, 1764664000000)

    # 6a) Cách 1 — Batch ban đêm: "chụp ảnh" bảng hiện tại
    batch_rows = db.extract_nightly_batch(since_ts_ms=0)
    batch_shipment_ids = [r["shipment_id"] for r in batch_rows]
    batch_saw_delete = delete_shipment_id in batch_shipment_ids
    hop_status_in_batch = [r["status"] for r in batch_rows if r["shipment_id"] == hop_shipment_id]
    batch_saw_intermediate_failed = "DELIVERY_FAILED" in hop_status_in_batch

    # 6b) Cách 2 — CDC: đọc toàn bộ nhật ký WAL qua bookmark
    cdc_events = db.read_cdc_events("logix_m1_slot", include_tombstones=True, advance_slot=True)

    # Sự kiện xóa: đúng mã đơn, value là dict (không phải None), op == "d"
    cdc_delete_events = [
        e for e in cdc_events
        if e["key"] == delete_shipment_id
        and isinstance(e["value"], dict)
        and e["value"]["op"] == "d"
    ]
    # Bia mộ: đúng mã đơn và value là None
    tombstone_events = [
        e for e in cdc_events
        if e["key"] == delete_shipment_id and e["value"] is None
    ]
    # Mọi trạng thái của LX-HOP-001 theo đúng thứ tự xảy ra
    cdc_hop_statuses = [
        e["value"]["after"]["status"]
        for e in cdc_events
        if e["key"] == hop_shipment_id
        and isinstance(e["value"], dict)
        and e["value"]["after"] is not None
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
    # Mọi lệnh bên trong "with" thuộc CÙNG 1 transaction:
    # thoát bình thường -> COMMIT; có lỗi (exception) -> ROLLBACK tất cả
    with db.transaction():
        # Việc 1: lưu đơn hàng
        db.insert_shipment(order)

        # Giả lập sự cố xảy ra GIỮA hai việc (để test chứng minh rollback)
        if fail_after_order:
            raise RuntimeError("Simulated mid-tx failure")

        # Việc 2: viết "tờ thông báo" vào bảng outbox
        db.insert_outbox_event(
            {
                "id": event_id,                         # mã sự kiện (duy nhất)
                "aggregatetype": "Shipment",            # loại đối tượng -> quyết định topic
                "aggregateid": order["shipment_id"],    # mã đơn -> làm Kafka key
                "type": event_type,                     # tên sự kiện, vd "ShipmentCreated"
                "payload": order,                       # nội dung đơn hàng
            }
        )
    # Ra khỏi "with" mà không lỗi = đã COMMIT thành công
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
    # Quy tắc 1: tên topic theo chuẩn Debezium Outbox Event Router
    topic = f"{topic_prefix}.outbox.event.{outbox_record['aggregatetype']}"

    # Quy tắc 2: key = mã đơn (đổi sang chuỗi cho chắc)
    key = str(outbox_record["aggregateid"])

    # Quy tắc 3: payload trong DB lưu dạng chuỗi JSON -> đổi lại thành dict
    payload = outbox_record["payload"]
    if isinstance(payload, str):
        payload = json.loads(payload)

    # Quy tắc 4: header mang theo mã sự kiện + loại sự kiện
    headers = {
        "event_id": outbox_record["id"],
        "event_type": outbox_record["type"],
    }

    # Gửi lên "băng chuyền" Kafka, trả về message vừa gửi
    return broker.produce(topic=topic, key=key, value=payload, headers=headers)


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
    # Lấy các message CHƯA commit, sắp theo LSN (thứ tự xảy ra trong DB nguồn)
    messages = broker.poll_ordered_by_lsn(topic, group_id)

    processed = 0
    # Ghi nhớ offset lớn nhất đã đọc trên từng partition (để commit ở cuối)
    max_offset_by_partition: Dict[int, int] = {}

    for msg in messages:
        prev = max_offset_by_partition.get(msg.partition, -1)
        max_offset_by_partition[msg.partition] = max(prev, msg.offset)

        if msg.value is None:
            # Tombstone ("bia mộ"): không có dữ liệu -> không ghi gì vào sink
            processed += 1
        else:
            op = msg.value["op"]
            lsn = int(msg.value["lsn"])

            if sink.mode == "merge":
                if op in ("c", "u", "r"):
                    after = msg.value["after"]
                    # Upsert: có rồi thì ghi đè, chưa có thì thêm -> idempotent
                    sink.upsert_shipment(
                        shipment_id=after["shipment_id"],
                        depot_id=after["depot_id"],
                        cod_amount_vnd=after["cod_amount_vnd"],
                        status=after["status"],
                        lsn=lsn,
                    )
                elif op == "d":
                    before = msg.value.get("before") or {}
                    shipment_id = before.get("shipment_id", msg.key)
                    sink.delete_shipment(shipment_id, lsn)

            elif sink.mode == "append":
                if op in ("c", "u", "r"):
                    after = msg.value["after"]
                    # Append: luôn thêm dòng mới -> chạy lại là bị trùng
                    sink.append_shipment(
                        shipment_id=after["shipment_id"],
                        depot_id=after["depot_id"],
                        cod_amount_vnd=after["cod_amount_vnd"],
                        status=after["status"],
                        lsn=lsn,
                    )
                # op == "d": append sink không xóa được dòng cũ -> bỏ qua

            processed += 1

        # Giả lập consumer "ngất" sau N message, TRƯỚC khi kịp commit offset
        if crash_after_n is not None and processed == crash_after_n:
            raise SimulatedCrashError(
                f"Consumer crashed after {processed} messages (offsets NOT committed)"
            )

    # Chỉ tới đây (xử lý xong cả lô, không crash) mới "ký sổ" commit offset
    for partition, highest_offset in max_offset_by_partition.items():
        broker.commit_offset(topic, group_id, partition, highest_offset + 1)

    return processed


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
    if events_path is None:
        events_path = RAW_DATA_DIR / "logix_cod_events.jsonl"
    topic = "logix.public.cod_shipments"

    def load_broker() -> LocalKafkaBroker:
        """Tạo 1 'băng chuyền' Kafka MỚI và nạp lại toàn bộ sự kiện CDC từ file."""
        broker = LocalKafkaBroker()
        broker.create_topic(topic, num_partitions=6)
        with open(events_path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                record = json.loads(line)
                broker.produce(topic, key=record["key"], value=record["value"])
        return broker

    def run_without_crash(mode: str) -> CodSinkTable:
        broker = load_broker()
        sink = CodSinkTable(mode=mode)
        consume_batch_with_sink(broker, topic, f"{mode}-nocrash", sink, crash_after_n=None)
        return sink

    def run_crash_then_replay(mode: str) -> CodSinkTable:
        broker = load_broker()
        sink = CodSinkTable(mode=mode)
        group_id = f"{mode}-crash"
        try:
            # Lần 1: chạy và "ngất" sau crash_after_n message
            consume_batch_with_sink(broker, topic, group_id, sink, crash_after_n=crash_after_n)
        except SimulatedCrashError:
            # Lần 2: khởi động lại, đọc lại từ offset CHƯA commit (= từ đầu)
            consume_batch_with_sink(broker, topic, group_id, sink, crash_after_n=None)
        return sink

    # Lượt 1 — Golden: merge, không crash (đáp án chuẩn)
    golden = run_without_crash("merge")
    # Lượt 2 — Merge: crash rồi replay
    merge = run_crash_then_replay("merge")
    # Lượt 3 — Append baseline: append, không crash (đối chứng)
    append_baseline = run_without_crash("append")
    # Lượt 4 — Append: crash rồi replay
    append = run_crash_then_replay("append")

    golden_count = golden.row_count()
    golden_total = golden.total_cod_vnd()
    golden_sha = golden.sha256_checksum()

    merge_count = merge.row_count()
    merge_total = merge.total_cod_vnd()
    merge_sha = merge.sha256_checksum()

    append_count = append.row_count()
    append_total = append.total_cod_vnd()
    append_sha = append.sha256_checksum()

    baseline_count = append_baseline.row_count()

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
        "append_baseline_count": baseline_count,
        "append_baseline_total_cod_vnd": append_baseline.total_cod_vnd(),
        "append_baseline_sha256": append_baseline.sha256_checksum(),
        "replay_extra_rows": append_count - baseline_count,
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
    slot = "logix_cod_slot"

    # 1) Tạo database + đặt "bookmark" (replication slot) ở đầu nhật ký WAL
    db = SourceDatabase()
    db.create_replication_slot(slot, start_lsn=0)

    # 2) Tắt connector NHƯNG quên gỡ bookmark, rồi DB vẫn tiếp tục ghi
    #    (bảng audit_noise không thuộc publication -> CDC không quan tâm,
    #     nhưng WAL của nó vẫn bị giữ lại vì bookmark còn đứng ở LSN 0)
    db.pause_connector(slot)
    db.write_noise_events(count=noise_writes, bytes_each=4096)

    # 3) Đo độ "tụt hậu" của bookmark (bao nhiêu byte WAL bị giữ lại)
    lag_while_paused_bytes = db.get_slot_lag_bytes(slot)
    alert_triggered = lag_while_paused_bytes > wal_alert_threshold_bytes

    # 4) Cách cứu A — Heartbeat: bật lại connector, ghi 1 nhịp tim vào bảng
    #    thuộc publication -> bookmark được dời tới cuối nhật ký
    db.resume_connector(slot)
    db.emit_heartbeat(slot)
    lag_after_heartbeat_bytes = db.get_slot_lag_bytes(slot)

    # 5) Cách cứu B — Ngừng hẳn connector: gỡ bookmark rồi dọn WAL cũ
    db.drop_replication_slot(slot)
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
    # 1) Lấy "mẫu đơn" mới nhất đã đăng ký
    prev_schema = registry.get_latest_schema(subject)

    # 2) Chưa có phiên bản nào -> phiên bản đầu tiên luôn được chấp nhận
    if prev_schema is None:
        version = registry.register_raw(subject, candidate_schema)
        return {
            "compatible": True,
            "registered_version": version,
            "breaking_fields": [],
            "reasons": [],
        }

    # 3) Đổi danh sách trường thành dict {tên_trường: định_nghĩa} để tra cứu nhanh
    prev_fields = {f["name"]: f for f in prev_schema.get("fields", [])}
    new_fields = {f["name"]: f for f in candidate_schema.get("fields", [])}

    breaking_fields: List[str] = []
    reasons: List[str] = []

    # 4) So sánh từng trường của mẫu đơn mới với mẫu cũ
    for name, field in new_fields.items():
        if name not in prev_fields:
            # Trường MỚI: dữ liệu cũ không có trường này.
            # Bắt buộc mà không có giá trị mặc định -> consumer mới không đọc được dữ liệu cũ
            if field.get("required", False) and "default" not in field:
                breaking_fields.append(name)
                reasons.append(
                    f"Field '{name}' is new, required and has no default "
                    f"-> old records cannot be read by the new schema"
                )
        else:
            # Trường CŨ: không được đổi kiểu dữ liệu
            old_type = prev_fields[name].get("type")
            new_type = field.get("type")
            if new_type != old_type:
                breaking_fields.append(name)
                reasons.append(
                    f"Field '{name}' changed type from '{old_type}' to '{new_type}'"
                )

    # 5) Có vi phạm -> từ chối, KHÔNG đăng ký
    if breaking_fields:
        return {
            "compatible": False,
            "registered_version": None,
            "breaking_fields": breaking_fields,
            "reasons": reasons,
        }

    # Không vi phạm -> đăng ký phiên bản mới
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
