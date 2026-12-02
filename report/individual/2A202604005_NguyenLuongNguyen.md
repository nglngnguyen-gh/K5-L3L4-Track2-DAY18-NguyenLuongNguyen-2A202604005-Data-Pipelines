# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Nguyễn Lương Nguyên
- MSSV: 2A202604005
- Lớp: L3B
- Repo bài nộp: https://github.com/nglngnguyen-gh/K5-L3L4-Track2-DAY18-NguyenLuongNguyen-2A202604005-Data-Pipelines
- Commit được nộp: `f35653d` (code M1–M5 + log)
- Python, hệ điều hành và phiên bản dependency thực tế: Python 3.12.10, Windows 11 (10.0.26300), pytest 8.4.2 (venv `.venv`)

## 2. Tóm tắt cách làm

Checkpoint đã hoàn thành: CP0, CP1 (M1), CP2 (M2), CP3 (M3), CP4 (M4), CP5 (M5). Code nằm trong [`lab/src/template.py`](../../lab/src/template.py); không sửa engine, raw-data, test hay FROZEN (`check_frozen.py`: FROZEN OK 17/17).

Mỗi lệnh ghi vào bảng nguồn `cod_shipments` đều sinh một bản ghi WAL có LSN tăng dần; replication slot nhớ `confirmed_flush_lsn` để connector đọc tiếp các bản ghi WAL thuộc publication sau mốc đó và đổi thành CDC event theo dạng Debezium (`op`, `before`, `after`, `lsn`, thêm tombstone khi delete). Event được produce lên Kafka topic với key là khóa chính, consumer đọc các offset chưa commit, ghi vào sink rồi mới commit offset. Outbox nằm ngay ở bảng nguồn: service ghi order và một dòng `outbox_events` trong cùng một transaction, CDC đọc bảng outbox và Outbox Event Router chuyển dòng đó thành message nghiệp vụ trên topic `logix.outbox.event.Shipment`; cách này tránh dual write giữa DB và Kafka. M3 chạy bốn lượt đối chứng {merge, append} × {không crash, crash rồi replay}: golden cho đáp án đúng, merge replay chứng minh idempotent, append baseline tách phần sai do kiểu sink, append replay đo phần sai thêm do replay — thiếu một lượt thì không phân biệt được sai số đến từ đâu. Engine mô phỏng khác hệ thật ở chỗ: DB là SQLite in-memory, WAL là một bảng `wal_log` với LSN là số nguyên và kích thước payload ước lượng, slot chỉ là một dòng trong bảng; Kafka là broker trong bộ nhớ, hash MD5 để chia partition, không có replication, retention hay rebalance; Schema Registry chỉ so sánh danh sách field dạng dict chứ không phân tích Avro thật.

## 3. Kết quả và bằng chứng

Log chạy thật (sau `python lab/tools/check_frozen.py` → FROZEN OK):

| Lệnh | Log | Kết quả |
|---|---|---|
| `python lab/tools/test_lab.py lab/tests/autograder -q` | [`lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt) | 10 passed, exit 0 |
| `python lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q` | [`lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt) | 18 passed, exit 0 |

Smoke `python lab/src/template.py` chạy hết M1–M5 không crash.

### M1 — Delete Visibility

- Hàm: `run_delete_visibility_drill` · Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m1 -q` → 2 passed · Commit `f35653d`
- Quan sát:
  - Batch (`extract_nightly_batch`): không có `LX-DEL-001`; không dòng nào ở trạng thái `DELIVERY_FAILED` (`batch_saw_delete=False`, `batch_saw_intermediate_failed=False`).
  - CDC (`read_cdc_events`, slot `logix_m1_slot`): 1 event `op='d'` cho `LX-DEL-001` (`before` có dữ liệu, `after=None`), 1 tombstone `{"key": "LX-DEL-001", "value": None}`; trạng thái của `LX-HOP-001` theo thứ tự: `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`.

**Giải thích:** Batch chỉ chụp trạng thái *hiện tại* của bảng lúc chạy: dòng đã bị hard-delete không còn để SELECT, còn `DELIVERY_FAILED` đã bị ghi đè bằng `COD_COLLECTED` trước khi batch chạy, nên cả hai đều mất. CDC đọc WAL, nơi lưu *mọi* thay đổi theo thứ tự LSN, nên thấy đủ từng bước và cả lệnh delete (kèm `before`). Tombstone là message có key nhưng `value = null`; với topic bật log compaction, Kafka chỉ giữ message mới nhất của mỗi key, và tombstone báo rằng key đó đã bị xóa, nên sau compaction các bản cũ của `LX-DEL-001` bị dọn hẳn, consumer mới đọc lại topic sẽ không "hồi sinh" dòng đã xóa. Vì tombstone có `value is None`, consumer phải kiểm tra điều này trước khi đọc `value["op"]` hay `value["after"]`; nếu không sẽ gặp `TypeError: 'NoneType' object is not subscriptable`, consumer crash, offset không được commit và lần khởi động lại lại đọc đúng message đó rồi crash tiếp (vòng lặp poison message).

### M2 — Transactional Outbox

- Hàm: `write_order_and_outbox_atomic`, `route_outbox_event` · Lệnh: `... -k m2 -q` → 3 passed · Commit `f35653d`
- Quan sát:
  - Ghi thành công: `cod_shipments` 1 dòng, `outbox_events` 1 dòng, `aggregateid = LX-OBX-01`.
  - Tiêm lỗi (`fail_after_order=True`): `RuntimeError` được ném ra sau khi ghi order, trước khi ghi outbox → cả hai bảng 0 dòng.
  - Routing: topic `logix.outbox.event.Shipment`, key = `aggregateid`, value = payload JSON đã parse, headers `event_id`, `event_type`; 3 sự kiện của `LX-KEY-99` cùng 1 partition, đúng thứ tự `CREATED → IN_TRANSIT → COD_COLLECTED`.

**Giải thích:** Dual write là khi service phải ghi vào hai hệ thống độc lập (DB và Kafka) bằng hai bước riêng, không có transaction chung. Kịch bản lỗi: service INSERT order vào DB và commit thành công, rồi process chết (hoặc Kafka timeout) trước khi gửi event `ShipmentCreated` → DB có đơn nhưng hệ thống đối soát COD không bao giờ biết; ngược lại nếu gửi event trước rồi DB rollback thì downstream nhận event của một đơn không tồn tại. Với outbox, order và dòng outbox nằm trong *cùng một* transaction của DB: hoặc cả hai cùng commit, hoặc cả hai cùng rollback (đúng như lượt tiêm lỗi: 0/0 dòng). Việc đưa event lên Kafka do CDC đọc WAL đảm nhận, nên chỉ cần transaction commit là event chắc chắn sẽ được phát (ít nhất một lần). Key phải là `aggregateid` vì Kafka chọn partition theo hash của key, và chỉ đảm bảo thứ tự *trong một partition*; dùng `aggregateid` thì mọi event của cùng một shipment luôn vào cùng partition và được đọc đúng thứ tự `CREATED → IN_TRANSIT → COD_COLLECTED`. Nếu dùng key ngẫu nhiên (như `event_id`), các event của một đơn có thể rơi vào nhiều partition và consumer có thể xử lý `COD_COLLECTED` trước `CREATED`.

### M3 — Crash-and-Replay Proof

- Hàm: `consume_batch_with_sink`, `run_crash_and_replay_proof` · Lệnh: `... -k m3 -q` → 2 passed · Commit `f35653d`
- Dữ liệu: `lab/raw-data/logix_cod_events.jsonl` (14 message: 13 CDC event + 1 tombstone), `crash_after_n=4`.

| Lượt | Sink | Crash | Số dòng | Tổng COD (đ) | SHA-256 |
|---|---|---|---:|---:|---|
| 1. Golden | merge | không | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 2. Merge replay | merge | sau 4 msg | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 3. Append baseline | append | không | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| 4. Append replay | append | sau 4 msg | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

- `merge_matches_golden = True`, `append_corrupted = True`, `replay_extra_rows = 16 − 12 = 4`.
- Edge test: crash sau 2 và sau 8 message đều cho merge khớp golden, cùng SHA-256.

**Giải thích:**

- *Vì sao replay:* Consumer đi theo thứ tự "ghi sink trước, commit offset sau". Ở lượt crash, 4 message đầu (LSN 101–104) đã được ghi vào sink, nhưng `SimulatedCrashError` xảy ra trước bước commit, nên offset của consumer group vẫn ở 0. Khi khởi động lại, broker chỉ biết offset đã commit nên trả lại *toàn bộ* 14 message, gồm cả 4 message đã ghi. Đây là at-least-once: không mất message nào, nhưng có message được xử lý hai lần. (Nếu commit trước rồi mới ghi sink thì crash ở giữa sẽ làm *mất* dữ liệu — at-most-once, còn tệ hơn với đối soát tiền.)
- *Sai số do kiểu sink append (12 so với 5 dòng):* Append ghi mỗi event `c`/`u` thành một dòng mới chứ không cập nhật theo `shipment_id`, và bỏ qua event `d`. 13 CDC event gồm 12 event `c`/`u` và 1 event `d` → 12 dòng. Vì vậy `LX-2001` có 3 dòng (CREATED, DELIVERY_FAILED, COD_COLLECTED), `LX-2004`, `LX-2005` mỗi đơn 2 dòng, `LX-2003` đã bị xóa ở nguồn vẫn còn 1 dòng, và `LX-2002` có 3 dòng vì file dữ liệu chứa sẵn một event trùng (LSN 109 xuất hiện hai lần — mô phỏng upstream cũng giao at-least-once). Tổng COD bị cộng nhiều lần: 1.500.000 + 2.550.000 + 1.200.000 + 700.000 + 1.900.000 + 0 = 7.850.000 đ thay vì 2.650.000 đ. Sai số này có sẵn kể cả khi không crash, nên phải có lượt baseline để tách nó ra.
- *Sai số tăng thêm do replay (16 so với 12, đúng +4):* Consumer xử lý theo LSN, crash ngay sau message thứ 4 (`crash_after_n=4`), cả 4 đều là event `c`/`u` (LX-2001 c, LX-2002 c, LX-2003 c, LX-2001 u) nên đã chèn 4 dòng. Replay đọc lại từ offset 0 và chèn lại 4 dòng đó một lần nữa, các message còn lại chỉ xử lý một lần → đúng 4 dòng dư, tổng COD dư 500.000 + 850.000 + 1.200.000 + 500.000 = 3.050.000 đ (7.850.000 → 10.900.000). Số dòng dư bằng đúng số message đã ghi sink nhưng chưa commit offset trước khi crash.
- *Vì sao merge khớp golden:* Merge upsert theo khóa `shipment_id` nên ghi lại cùng một event chỉ ghi đè dòng đó bằng chính giá trị cũ (idempotent), không tạo dòng mới. Điều kiện `excluded.last_lsn >= last_lsn` chặn event cũ ghi đè trạng thái mới hơn khi replay đọc lại LSN thấp; mốc delete (`_delete_lsn`) ghi nhớ LSN của lệnh xóa nên event `c` LSN 103 của `LX-2003` được replay sau đó không thể "hồi sinh" dòng đã xóa ở LSN 108. Vì thế dù xử lý một message bao nhiêu lần, trạng thái cuối chỉ phụ thuộc event có LSN lớn nhất của mỗi khóa → cùng 5 dòng, cùng 2.650.000 đ, cùng SHA-256 với golden (và đúng cả khi crash sau 2 hay 8 message). Nói cách khác: at-least-once + sink idempotent = kết quả exactly-once.

### M4 — Replication Slot Hygiene

- Hàm: `run_slot_hygiene_drill` · Lệnh: `... -k m4 -q` → 1 passed · Commit `f35653d`
- Quan sát (`noise_writes=12`, ngưỡng 32.768 byte):

| Thời điểm | Giá trị |
|---|---:|
| Lag khi connector tạm dừng | 50.918 byte → `alert_triggered = True` |
| WAL đang giữ khi tạm dừng | 50.918 byte |
| Lag sau resume + heartbeat | 0 byte |
| WAL còn giữ sau drop slot + reclaim | 0 byte |

**Giải thích:** WAL là chung cho cả cluster, không chia theo publication; slot chỉ nhớ một mốc LSN và DB không được xóa bất kỳ đoạn WAL nào sau mốc đó. Khi connector dừng, slot vẫn tồn tại nhưng inactive nên `confirmed_flush_lsn` đứng yên ở 0, trong khi 12 lần ghi nhiễu (không thuộc publication) vẫn sinh WAL; lag được tính bằng tổng byte WAL sau mốc của slot nên tăng lên 50.918 byte, vượt ngưỡng 32.768 và bắn cảnh báo. Ngay cả khi connector chạy lại, nếu bảng được theo dõi không có thay đổi nào thì connector không nhận được event để xác nhận LSN mới, mốc vẫn bị kẹt. Heartbeat ghi định kỳ vào một bảng nằm trong publication (`debezium_heartbeat`), tạo ra một event để connector xác nhận LSN vượt qua phần WAL nhiễu → lag về 0 và DB được phép dọn WAL. Chọn heartbeat khi connector chỉ dừng tạm thời hoặc bảng nguồn ít ghi mà connector vẫn cần chạy tiếp; chọn drop slot khi connector bị bỏ hẳn hoặc dừng quá lâu đến mức WAL đe dọa làm đầy ổ đĩa của DB nguồn. Đánh đổi của drop slot: WAL sau mốc bị dọn nên các thay đổi trong khoảng đó không thể đọc lại qua CDC; khi muốn bật lại phải tạo slot mới và chạy initial snapshot cho toàn bộ bảng (tốn tài nguyên và có thể tạo trùng lặp ở downstream).

### M5 — Schema Evolution BACKWARD

- Hàm: `check_schema_evolution_backward` · Lệnh: `... -k m5 -q` → 2 passed · Commit `f35653d`
- Quan sát (subject `logix.public.cod_shipments-value`):

| Schema | compatible | registered_version | breaking_fields | Lý do trả về |
|---|---|---|---|---|
| v1_baseline | True | 1 | – | Chưa có schema trước, đăng ký baseline |
| v2_additive_with_default | True | 2 | – | Trường mới `cod_fee_vnd` có default |
| v3_breaking_required_no_default | False | None | `customs_clearance_code` | Trường mới, bắt buộc, không default |
| v4_breaking_type_change | False | None | `cod_amount_vnd` | Đổi type `int` → `string` |

**Giải thích:** BACKWARD nghĩa là consumer dùng schema mới phải đọc được dữ liệu được ghi bằng schema cũ (ví dụ message cũ còn nằm trong topic). Message cũ không hề có trường mới, nên reader chỉ điền được trường đó nếu schema khai báo default (`cod_fee_vnd` → v2 hợp lệ); trường bắt buộc không có default như `customs_clearance_code` thì reader không có giá trị nào để điền → lỗi khi giải mã (v3 bị từ chối). Đổi type `cod_amount_vnd` từ `int` sang `string` làm reader mới gặp dữ liệu cũ kiểu int ở chỗ nó chờ string, và mọi logic tính tổng tiền phía sau cũng sai → v4 bị từ chối. Bộ kiểm của lab giản lược so với Avro/Schema Registry thật: chỉ so với phiên bản mới nhất (không có `BACKWARD_TRANSITIVE`), chỉ xét thêm field và đổi type, không xét xóa field, đổi tên/alias, union `["null", ...]`, type promotion hợp lệ của Avro (`int` → `long`), kiểu lồng nhau (record, array, enum); cũng không có schema ID nhúng trong message hay REST API như Confluent Schema Registry.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Không thực hiện phần tham khảo Docker/dbt.

## 4. Quyết định kỹ thuật

**Quyết định: ghi sink trước, commit offset sau, và không commit khi crash (M3, `consume_batch_with_sink`).**

- Đầu vào: các message chưa commit của consumer group (`poll_ordered_by_lsn`), một sink (merge hoặc append) và tùy chọn `crash_after_n`. Đầu ra: số message đã xử lý; offset `msg.offset + 1` của từng partition chỉ được commit một lần ở cuối batch khi không có lỗi.
- Lý do: với dữ liệu đối soát tiền COD, mất một event (ví dụ `COD_COLLECTED`) nguy hiểm hơn xử lý trùng. Thứ tự này đảm bảo at-least-once: mọi message đã commit chắc chắn đã nằm trong sink. Tombstone vẫn được tính là đã xử lý để offset tiến qua nó.
- Đánh đổi: đổi lại sẽ có xử lý trùng khi crash, nên bắt buộc sink phải idempotent (merge theo khóa + chặn LSN); với sink append thì cách làm này gây sai tổng tiền như lượt 4. Commit một lần cuối batch cũng làm số message phải replay lớn hơn so với commit thường xuyên.
- So với production: Kafka thật commit offset qua `__consumer_offsets` (thường `enable.auto.commit=false` rồi `commitSync` sau khi ghi), có rebalance khiến partition chuyển sang consumer khác giữa chừng, và sink thường là warehouse dùng `MERGE`/upsert (ví dụ dbt incremental `unique_key`) hoặc lưu offset cùng transaction với dữ liệu để đạt exactly-once. Kafka còn có producer idempotent và transaction (EOS), nhưng chỉ áp dụng khi cả đầu ra cũng là Kafka. Trong lab, crash chỉ là một exception, offset là một dict trong bộ nhớ, và không có rebalance hay nhiều consumer song song.

## 5. Khó khăn và cách xử lý

Dữ kiện có thật trong quá trình làm:
- Smoke `python lab/src/template.py` từng crash ở M2 với `KeyError: 'updated_at_ms'` vì order trong `main()` không có `updated_at_ms`. Sửa: gán mặc định thời gian hiện tại cho `updated_at_ms` trước khi ghi. Kiểm lại: smoke chạy hết M1–M5, toàn bộ test 33 passed.

**Mô tả:** Các test M2 đều truyền order có đủ `updated_at_ms` nên pytest xanh, nhưng khi chạy thử `python lab/src/template.py` thì `main()` tạo order không có trường này, `insert_shipment` và việc dựng `created_at_ms` cho outbox đọc `order["updated_at_ms"]` nên bị `KeyError`. Cách tái hiện: chạy smoke script, lỗi xuất hiện ngay ở bước M2. Cách sửa: copy order thành dict mới rồi `setdefault("updated_at_ms", now_ms)`, dùng chung giá trị đó cho cả dòng order và `created_at_ms` của outbox (không sửa dict của người gọi). Kiểm lại: chạy lại smoke hết M1–M5, chạy lại toàn bộ test vẫn xanh. Bài học: test xanh chưa đủ, cần chạy cả đường chạy thật.

Khó khăn khác:
- Lúc đầu nhầm tombstone là một "event delete" thứ hai; sau khi đọc `read_cdc_events` mới hiểu event `op='d'` mang dữ liệu `before` cho consumer, còn tombstone (`value=None`) là để log compaction xóa key, và consumer phải bỏ qua nó trước khi đọc payload.
- Ban đầu thắc mắc vì sao append baseline là 12 dòng chứ không phải 11 (12 event `c`/`u` trừ trùng); kiểm tra file `logix_cod_events.jsonl` thì thấy event LSN 109 của `LX-2002` xuất hiện hai lần — đây là bản trùng có chủ đích, và merge xử lý được nhờ upsert theo khóa.
- Phân biệt offset (vị trí trong partition Kafka, consumer commit) với LSN (vị trí trong WAL của DB, slot xác nhận): crash ở M3 liên quan đến offset, còn lag ở M4 liên quan đến LSN của slot.

## 6. Tự đánh giá và sử dụng AI

| CP | Điểm tối đa | Bằng chứng | Tự đánh giá |
|---|---:|---|---|
| M1 Delete Visibility | 15 | log core, mục 3/M1 | 15 — batch không thấy delete/trạng thái trung gian; CDC có `op='d'`, tombstone và đủ 4 trạng thái |
| M2 Transactional Outbox | 20 | log core, mục 3/M2 | 20 — ghi thành công 1/1 dòng, lỗi 0/0 dòng; topic, key, headers đúng, cùng partition và đúng thứ tự |
| M3 Crash-and-Replay | 35 | log core + edge, mục 3/M3 | 35 — merge khớp golden (5 dòng, 2.650.000 đ, cùng SHA-256), append 12 → 16 dòng; edge crash 2/8 cũng khớp |
| M4 Slot Hygiene | 15 | log core, mục 3/M4 | 15 — lag 50.918 > 32.768 byte, heartbeat về 0, drop + reclaim về 0 |
| M5 Schema BACKWARD | 15 | log core, mục 3/M5 | 15 — v1, v2 được chấp nhận; v3, v4 bị từ chối kèm tên trường và lý do |

Sử dụng AI (khai báo trung thực — kiểm tra lại cho đúng với những gì bạn đã làm):
- Công cụ: Claude Code (Claude Opus 5.5) trong VS Code.
- Mục đích: tóm tắt yêu cầu lab; viết code mẫu cho TODO 1–7 trong `lab/src/template.py`; chạy test, lưu log và commit;
- Tự kiểm chứng: đọc lại code của `consume_batch_with_sink` và `CodSinkTable.upsert_shipment`/`delete_shipment` trong `pipeline_engine.py` để hiểu chặn LSN và mốc delete; tự tính lại 12 dòng / 7.850.000 đ của append baseline và 4 dòng / 3.050.000 đ dư của append replay từ file `logix_cod_events.jsonl`; chạy lại `python lab/tools/check_frozen.py`, hai lệnh pytest ở mục 3 và smoke `python lab/src/template.py`. Tôi giải thích được khi vấn đáp: thứ tự ghi sink/commit offset và lý do replay, vì sao merge idempotent, vai trò tombstone, outbox và key `aggregateid`, slot inactive giữ WAL và heartbeat, quy tắc BACKWARD.

## 7. Tài liệu tham khảo

- Tài liệu trong repo: `docs/student_guide.md`, `docs/exercises.md`, `docs/CHECKPOINTS.md`, `docs/RUBRIC.md`, `lab/src/pipeline_engine.py`.
- Không dùng nguồn ngoài ngoài tài liệu trong repo.
