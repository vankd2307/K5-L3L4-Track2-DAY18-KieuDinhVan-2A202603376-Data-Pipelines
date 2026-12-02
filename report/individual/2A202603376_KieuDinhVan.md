# Báo cáo cá nhân — Lab 18: Data Pipelines

## 1. Thông tin

- Họ và tên: Kiều Đình Văn
- MSSV: 2A202603376
- Lớp: L34-track2-H201
- Repo bài nộp: https://github.com/vankd2307/K5-L3L4-Track2-DAY18-KieuDinhVan-2A202603376-Data-Pipelines
- Commit được nộp: 68c0c79 (chốt code M1–M5, log pytest và báo cáo; commit ngay sau chỉ điền mã này vào báo cáo)
- Môi trường: Python 3.12.6, Windows 11, pytest 8.4.2

## 2. Tóm tắt cách làm

Trong lab này, em mô phỏng một luồng dữ liệu thay đổi từ nguồn đến kho phân tích. Ở M1, em so sánh việc đọc trạng thái hiện tại theo batch với việc đọc lịch sử thay đổi bằng CDC. Ở M2, em ghi đơn hàng và sự kiện outbox trong cùng transaction rồi định tuyến sự kiện theo topic và key. Ở M3, consumer đọc message, ghi sink rồi mới commit offset; em chạy các trường hợp merge và append cả khi không crash lẫn khi crash rồi replay. M4 mô phỏng replication slot bị dừng, WAL bị giữ lại và hai cách xử lý. M5 kiểm tra các phiên bản schema theo quy tắc BACKWARD.

Phần chạy được là engine Python dùng SQLite và các lớp cục bộ để mô phỏng database, WAL, Kafka, sink và schema registry. Đây không phải một cụm PostgreSQL, Kafka hay Debezium thật: WAL, LSN, partition, offset, replication slot và hành vi sink được biểu diễn bằng code trong lab. Vì vậy kết quả chứng minh logic của bài tập trong mô phỏng, không phải benchmark hay bằng chứng vận hành production.

## 3. Kết quả và bằng chứng

Code thực hiện nằm tại [`lab/src/template.py`](../../lab/src/template.py). Log kiểm thử hiện có là [`pytest-core.txt`](../../lab/results/pytest-core.txt) và [`pytest-edge.txt`](../../lab/results/pytest-edge.txt). Core chạy **10 passed**; edge và frozen chạy **18 passed**. Em cũng đối chiếu các số liệu M1–M5 bên dưới với lần chạy của mình.

### M1 — Delete Visibility

Batch cuối có 9 đơn và không còn `LX-DEL-001`, vì batch chỉ đọc các dòng còn tồn tại tại thời điểm truy vấn. Với `LX-HOP-001`, batch chỉ thấy trạng thái cuối `COD_COLLECTED`, không lưu lại bước `DELIVERY_FAILED`. CDC đọc lịch sử thay đổi nên có chuỗi `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`, cùng một sự kiện xóa (`op="d"`) và một tombstone.

Sự kiện xóa mô tả thao tác xóa và có thể chứa thông tin bản ghi trước đó. Tombstone là message cùng key nhưng `value=None`; nó báo cho phía Kafka compact rằng key này đã bị xóa. Tombstone không phải một trạng thái đơn hàng nên consumer phải nhận diện nó trước khi truy cập các trường trong payload.

Kiểm tra: `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k m1 -v` (**2 passed**) · Commit: `32dd217` · Log: `lab/results/pytest-core.txt`.

### M2 — Transactional Outbox

Ở bước ghi đơn và outbox, hai thao tác nằm trong cùng transaction. Khi tiêm lỗi giữa chừng, transaction rollback và cả `cod_shipments` lẫn `outbox_events` đều còn **0 dòng** cho thao tác đó. Khi thành công, event router gửi sự kiện vào topic `logix.outbox.event.Shipment`, dùng `aggregateid` làm key và đặt headers `event_id` cùng `event_type`. Em quan sát ba sự kiện của `LX-KEY-99` đi cùng một partition trong mô phỏng, nhờ đó giữ được thứ tự của các sự kiện theo đơn.

Kiểm tra: `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k m2 -v` (**3 passed**) · Commit: `bf2602d` · Log: `lab/results/pytest-core.txt`.

### M3 — Crash-and-Replay Proof

Em chạy bốn lượt đối chứng trên cùng bộ sự kiện:

| Lượt chạy | Số dòng | Tổng COD | Kết quả |
| --- | ---: | ---: | --- |
| Golden, merge không crash | 5 | 2.650.000đ | SHA-256 `f5f29671…98fa56` |
| Merge crash sau 4 message rồi replay | 5 | 2.650.000đ | SHA giống golden |
| Append không crash (baseline) | 12 | 7.850.000đ | Có lịch sử nhiều lần cập nhật |
| Append crash sau 4 message rồi replay | 16 | 10.900.000đ | Tăng thêm 4 dòng do replay |

Append baseline đã có 12 dòng dù không crash vì sink append ghi thêm một dòng cho mỗi sự kiện tạo/cập nhật, thay vì cập nhật một dòng hiện hành cho mỗi đơn như merge. Trong lượt append crash, bốn message đầu được xử lý và ghi vào sink trước khi consumer dừng. Vì offset chưa được commit, lần chạy lại đọc lại các message đó; append ghi chúng thêm lần nữa. Do đó trong 16 dòng, **4 dòng tăng thêm là do replay**; 12 dòng còn lại là kết quả bình thường của workload append. Hai lượt crash tại vị trí 2 và 8 cũng cho SHA của merge trùng golden.

Merge vẫn đúng vì thao tác upsert dùng mã đơn làm khóa logic: phát lại cùng một sự kiện cập nhật lại trạng thái của cùng dòng thay vì tạo một dòng mới. Sự kiện lặp vì vậy không làm thay đổi kết quả cuối. Việc so sánh số dòng, tổng COD và SHA-256 cho thấy sink sau replay khớp golden.

Kiểm tra: `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k m3 -v` (**2 passed**) · Commit: `c1054fb` · Log: `lab/results/pytest-core.txt`.

### M4 — Replication Slot Hygiene

Khi connector bị pause nhưng replication slot còn tồn tại, WAL được giữ lại để slot có thể đọc tiếp. Lần chạy ghi nhận lag **50.918 byte**, vượt ngưỡng **32.768 byte**, nên cảnh báo được bật. Sau khi resume và phát heartbeat, lag về **0 byte**. Khi drop slot rồi reclaim WAL, retained WAL cũng về **0 byte**.

Kiểm tra: `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k m4 -v` (**1 passed**) · Commit: `300842e` · Log: `lab/results/pytest-core.txt`.

### M5 — Schema Evolution BACKWARD

Schema v1 được đăng ký thành version 1. v2 được chấp nhận thành version 2 vì thêm `cod_fee_vnd` có giá trị mặc định, nên consumer dùng schema mới có thể đọc dữ liệu cũ không có trường này bằng giá trị mặc định. v3 bị từ chối vì thêm `customs_clearance_code` là trường bắt buộc nhưng không có default. v4 bị từ chối vì đổi kiểu `cod_amount_vnd` từ integer sang string: dữ liệu cũ lưu trường này dạng số, còn consumer dùng schema mới đòi chuỗi, nên consumer mới có thể lỗi khi đọc bản ghi cũ. Đây là vi phạm BACKWARD vì hướng tương thích cần bảo đảm schema mới đọc được dữ liệu được ghi theo schema cũ.

Kiểm tra: `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k m5 -v` (**2 passed**) · Commit: `b191097` · Log: `lab/results/pytest-core.txt`.

## 4. Quyết định kỹ thuật: chỉ commit offset sau khi xử lý hết batch

Trong consumer, em chỉ commit offset sau khi vòng lặp xử lý message hoàn tất. Nếu consumer crash sau khi đã ghi một phần sink nhưng trước khi commit, broker vẫn xem các offset đó là chưa xác nhận và lần chạy sau sẽ gửi lại. Đây là hành vi at-least-once: có thể xử lý trùng, nhưng tránh đánh dấu một message đã xong khi sink chưa được cập nhật.

Em không đặt commit trong `finally`, vì khối này cũng chạy khi có exception. Nếu crash sau bốn message mà `finally` vẫn commit offset qua các message đó, lần chạy sau sẽ bỏ qua chúng dù batch chưa hoàn tất. Với merge, phát lại an toàn nhờ upsert idempotent; với append, phát lại tạo dòng trùng như kết quả 16 dòng đã quan sát. Cách này ưu tiên không mất dữ liệu và yêu cầu sink xử lý được việc nhận lại message.

## 5. Khó khăn và cách xử lý

Điểm em cần phân biệt rõ là sự kiện delete và tombstone. Delete là payload CDC có `op="d"`, còn tombstone có `value=None`; nếu truy cập `msg.value["op"]` trước khi kiểm tra `None`, consumer sẽ lỗi. Em xử lý tombstone riêng và không ghi nó thành một dòng shipment trong sink.

Ở M3, em cần tách ảnh hưởng của append khỏi ảnh hưởng của replay. Append có nhiều dòng hơn merge ngay cả khi chạy bình thường vì lưu lịch sử sự kiện. Vì vậy em dùng lượt append baseline 12 dòng làm mốc; chỉ phần chênh từ 12 lên 16, tức 4 dòng, mới được tính là phần tăng do replay. Việc commit offset cũng cần đặt đúng sau vòng xử lý để mô phỏng được phát lại từ offset chưa xác nhận.

## 6. Tự đánh giá và sử dụng AI

Em đã dùng **Claude Code** để giải thích các khái niệm trong bài như CDC, tombstone, transactional outbox, commit offset, replay và schema compatibility, đồng thời hỗ trợ viết code cho các phần TODO. Em tự kiểm chứng kết quả bằng cách chạy test và xem số liệu thực tế: core **10/10 passed**, edge/frozen **18 passed**, cùng các kết quả M1–M5 được ghi trong báo cáo. Em cũng đối chiếu riêng bốn lượt M3 để xác nhận merge crash/replay có cùng SHA với golden và append tăng đúng 4 dòng so với baseline.

Đối chiếu rubric `docs/RUBRIC.md`:

| Tiêu chí | Điểm tối đa | Bằng chứng đạt | Phần chưa đạt |
| --- | ---: | --- | --- |
| CP1 / M1 — Delete Visibility | 15 | Batch 9 đơn, không có `LX-DEL-001`; CDC có đủ trạng thái trung gian, delete và tombstone. Kiểm tra M1: 2 passed. | Không |
| CP2 / M2 — Transactional Outbox | 20 | Khi lỗi, hai bảng đều 0 dòng; routing tới đúng topic, key `LX-KEY-99`, headers `event_id`/`event_type`; ba sự kiện cùng partition. Kiểm tra M2: 3 passed. | Không |
| CP3 / M3 — Crash-and-Replay Proof | 35 | Merge crash/replay cùng count, tổng COD và SHA với golden; append baseline 12 dòng, crash/replay 16 dòng, tăng 4 dòng. Kiểm tra M3: 2 passed. | Không |
| CP4 / M4 — Replication Slot Hygiene | 15 | Lag 50.918 byte vượt ngưỡng; heartbeat đưa lag về 0 và drop/reclaim đưa retained WAL về 0. Kiểm tra M4: 1 passed. | Không |
| CP5 / M5 — Schema Evolution BACKWARD | 15 | v1/v2 được chấp nhận; v3/v4 bị từ chối vì lý do tương thích đã nêu. Kiểm tra M5: 2 passed. | Không |

Log `lab/results/pytest-core.txt` ghi **10 passed** cho toàn bộ test M1–M5; số passed riêng từng milestone ở trên là kết quả các lần em chạy lệnh `-k mN -v`. Log `lab/results/pytest-edge.txt` ghi **18 passed** cho edge/frozen. Em không làm phần tham khảo S1 về Docker/dbt.

Từ các kết quả trên, các kiểm tra tự động hiện có đều xanh. Phần giới hạn là hệ thống chạy trong engine mô phỏng cục bộ; em chưa coi đây là kiểm thử tích hợp với PostgreSQL/Kafka thật. Khi vấn đáp, em có thể giải thích sự khác nhau giữa batch và CDC, vì sao append baseline có 12 dòng, vì sao replay làm tăng 4 dòng ở append và vì sao merge giữ nguyên SHA.

## 7. Tài liệu tham khảo

- Tài liệu hướng dẫn và rubric đi kèm Lab 18: `docs/student_guide.md`, `docs/CHECKPOINTS.md`, `docs/RUBRIC.md`.
- Dữ liệu đầu vào của lab: `lab/raw-data/logix_shipments_seed.json`, `lab/raw-data/logix_cod_events.jsonl`, `lab/raw-data/schema_versions.json`.
