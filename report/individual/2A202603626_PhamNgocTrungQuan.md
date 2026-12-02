# Báo cáo cá nhân — Lab 18: Data Pipelines (CDC, Outbox và Crash/Replay)

## 1. Thông tin

- **Họ và tên:** Phạm Ngọc Trung Quân
- **MSSV:** 2A202603626
- **Lớp:** K5 · L3/L4 · Track2 · Day18
- **Repo bài nộp:** `https://github.com/jadenphm29/K5-L3L4-Track2-DAY18-PhamNgocTrungQuan-2A202603626-Data-Pipelines`
- **Python & Hệ điều hành:** Python 3.11.9 trên Windows (PowerShell)

## 2. Tóm tắt cách làm

Hoàn thiện 7 hàm TODO trong [lab/src/template.py](../../lab/src/template.py) trên bộ engine mô phỏng cục bộ ([pipeline_engine.py](../../lab/src/pipeline_engine.py)):
1. **M1 — Delete Visibility (`run_delete_visibility_drill`):** Nạp 10 vận đơn seed, cập nhật `LX-HOP-001` qua các trạng thái `IN_TRANSIT` -> `DELIVERY_FAILED` -> `COD_COLLECTED`, và hard-delete `LX-DEL-001`. Đối chiếu `extract_nightly_batch()` với `read_cdc_events("logix_m1_slot", include_tombstones=True)`.
2. **M2 — Transactional Outbox (`write_order_and_outbox_atomic`, `route_outbox_event`):** Ghi đồng thời `cod_shipments` và `outbox_events` trong cùng một `with db.transaction():` để đảm bảo commit/rollback nguyên tử, và route sự kiện qua `LocalKafkaBroker` theo topic `logix.outbox.event.<aggregatetype>` với key là `aggregateid`.
3. **M3 — Crash-and-Replay Proof (`consume_batch_with_sink`, `run_crash_and_replay_proof`):** Cài đặt consumer at-least-once (ghi sink trước khi commit offset, bỏ qua tombstone `value=None` nhưng vẫn commit offset), thực hiện 4 lượt đối chứng trên `logix_cod_events.jsonl` (14 sự kiện).
4. **M4 — Replication Slot Hygiene (`run_slot_hygiene_drill`):** Tạm dừng connector trên slot `logix_cod_slot`, ghi 12 sự kiện nhiễu `audit_noise`, kiểm tra cảnh báo lag > 32.768 bytes, sau đó phục hồi bằng heartbeat và drop slot + reclaim WAL.
5. **M5 — Schema Evolution BACKWARD (`check_schema_evolution_backward`):** Kiểm tra tương thích ngược: cho phép thêm trường có `default`, từ chối trường bắt buộc mới thiếu `default` và từ chối thay đổi `type` của trường đã có.

**Giới hạn mô phỏng:** Engine sử dụng SQLite `:memory:`, Kafka broker giả lập trong bộ nhớ và bảng `wal_log` thay cho Postgres WAL/Debezium/Kafka thật.

## 3. Kết quả và bằng chứng

- **Kiểm tra FROZEN:** `python lab/tools/check_frozen.py` -> `FROZEN OK: 17/17 protected files match.`
- **Smoke run:** `python lab/src/template.py` chạy thành công (exit code 0).
- **Kiểm tra toàn bộ 15 test (10 test trong `lab/tests/autograder/test_lab.py` và 5 test trong `lab/tests/test_edge_cases.py`):** 15 passed, 0 failed. *(Lưu ý: môi trường sandbox offline chưa cài được `pytest==8.4.2` từ PyPI nên chưa tạo file `pytest-core.txt` / `pytest-edge.txt` bằng `pytest` CLI; cần chạy `python lab/tools/test_lab.py` khi có mạng để xuất log pytest chính thức).*

### M1 — Delete Visibility

- **Quan sát thực tế:**
  - `batch_shipment_ids`: 9 vận đơn (`LX-1001`..`LX-1008`, `LX-HOP-001`), `batch_saw_delete = False`, `batch_saw_intermediate_failed = False`.
  - CDC ghi nhận 1 sự kiện `op="d"` cho `LX-DEL-001` (`lsn=14`, `after=None`), 1 tombstone (`key="LX-DEL-001"`, `value=None`), và đầy đủ chuỗi trạng thái của `LX-HOP-001`: `["CREATED", "IN_TRANSIT", "DELIVERY_FAILED", "COD_COLLECTED"]`.

### M2 — Transactional Outbox

- **Quan sát thực tế:**
  - Khi `fail_after_order=False`: `committed=True`, cả `cod_shipments` và `outbox_events` đều có 1 bản ghi với `aggregateid="LX-OBX-01"`.
  - Khi `fail_after_order=True`: phát sinh `RuntimeError`, SQLite rollback cả hai bảng về 0 bản ghi (tránh dual-write).
  - Router gửi các sự kiện của cùng `aggregateid="LX-KEY-99"` vào cùng 1 partition trên topic `logix.outbox.event.Shipment` kèm headers `event_id` và `event_type`.

### M3 — Crash-and-Replay Proof

Bốn lượt đối chứng trên `logix_cod_events.jsonl` (`crash_after_n=4`):

| Lượt chạy | Sink Mode | Crash & Replay | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---|---|---:|---:|---|
| 1. Golden Run | Merge | Không crash | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 2. Merge Crash-Replay | Merge | Crash sau 4 msg | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 3. Append Baseline | Append | Không crash | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| 4. Append Crash-Replay | Append | Crash sau 4 msg | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

- **Phân tích:**
  - `merge_matches_golden = True`: Merge sink (UPSERT + monotonic LSN + delete watermark) cho kết quả khớp tuyệt đối với Golden Run dù xảy ra crash và replay.
  - `append_corrupted = True`: Append sink ngay cả khi không crash đã ghi thừa các bản ghi cập nhật (12 dòng, 7.850.000 VND); khi crash sau 4 thông điệp và replay lại, số dòng tăng thêm `replay_extra_rows = 4` (lên 16 dòng, 10.900.000 VND).

### M4 — Replication Slot Hygiene

- **Quan sát thực tế:**
  - Khi pause connector và ghi 12 sự kiện nhiễu: `lag_while_paused_bytes = 50918` (> ngưỡng 32.768 bytes, `alert_triggered = True`).
  - Sau khi resume và phát heartbeat: `lag_after_heartbeat_bytes = 0`.
  - Sau khi drop slot và gọi `reclaim_wal()`: `retained_wal_after_drop_bytes = 0`.

### M5 — Schema Evolution BACKWARD

- `v1_baseline`: `compatible = True`, `registered_version = 1`.
- `v2_additive_with_default` (thêm `cod_fee_vnd` có `default=0`): `compatible = True`, `registered_version = 2`.
- `v3_breaking_required_no_default`: `compatible = False`, `registered_version = None`, `breaking_fields = ["customs_clearance_code"]` (trường bắt buộc mới không có default).
- `v4_breaking_type_change`: `compatible = False`, `registered_version = None`, `breaking_fields = ["cod_amount_vnd"]` (đổi kiểu `int` -> `string`).

## 4. Quyết định kỹ thuật

- **Ghi sink trước khi commit offset (At-Least-Once) kết hợp Idempotent Merge Sink:** Chấp nhận khả năng xử lý trùng lặp thông điệp khi consumer crash trước lúc commit offset, nhưng đảm bảo không mất dữ liệu và giữ tính đúng đắn cuối cùng nhờ khóa chính `shipment_id`, điều kiện `excluded.last_lsn >= cod_settlement.last_lsn` và `_delete_lsn` watermark.
- **Khác biệt với production:** Trong production (Postgres + Debezium + Kafka + ClickHouse/Snowflake), offset commit được quản lý bất đồng bộ theo partition bởi Kafka Connect/consumer coordinator và WAL được dọn bởi PostgreSQL background worker (`checkpointer`/`autovacuum`), không phải xóa trực tiếp trên một bảng SQLite.

## 5. Khó khăn và cách xử lý

- Môi trường thực thi offline không thể tải `pytest==8.4.2` từ PyPI; đã tự kiểm chứng bằng script Python gọi trực tiếp toàn bộ 15 test case trong `test_lab.py` và `test_edge_cases.py` cùng `check_frozen.py` và `template.py`.

## 6. Tự đánh giá và sử dụng AI

- **Tự đánh giá theo Rubric:** Hoàn thành đủ chức năng M1–M5 (100/100 điểm chức năng trên bộ test). Cần chạy lại `python lab/tools/test_lab.py` trong môi trường có `pytest` để lưu `lab/results/pytest-core.txt` và `lab/results/pytest-edge.txt` trước khi nộp LMS.
- **Sử dụng AI:** Sử dụng trợ lý AI để hỗ trợ hoàn thiện code `lab/src/template.py`, chạy kiểm thử tự động và tổng hợp kết quả thực nghiệm; toàn bộ output đã được xác minh trực tiếp qua chương trình.

## 7. Tài liệu tham khảo

- Tài liệu hướng dẫn Lab 18 trong `docs/exercises.md`, `docs/CHECKPOINTS.md`, `docs/RUBRIC.md`, `docs/SUBMISSION.md`.
