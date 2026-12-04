# ShopLake V2 nghiệm thu phát hành

## Cổng R0–R7

| Cổng | Bằng chứng và phần cần xác nhận |
|---|---|
| R0 · Baseline V1 | Ba lần chạy Tiny trên k3d công bố cùng 10 dòng Bronze và 150.000 VND doanh thu thuần. Tổng thời gian từng lượt là 156,943 s, 130,344 s và 154,700 s. [Baseline k3d](shoplake-v2-k3d-baseline.md) |
| R1 · Java và Iceberg | Java ghi 10 dòng Tiny V1. Trino đọc lại event ID, payload và hash. Replay giữ nguyên ba snapshot. [Smoke test Java](shoplake-v2-k3d-baseline.md#r1--java--iceberg--trino) |
| R2 · Silver và Gold tăng dần | Bộ tích hợp Trino kiểm tra bootstrap, gap, hoàn tiền trễ, retry và version conflict trong namespace riêng. SQLite oracle xác nhận kết quả tại cùng W, 250.000 VND ở W100 và 150.000 VND ở W102. Chạy lại đối soát trên quy mô Pilot và Standard trước khi cutover. [Kiểm thử Silver](../dbt_v2/SILVER.md#live-acceptance) |
| R3 · Nguồn V2 | Java source hỗ trợ snapshot, CDC, producer resume và file spool với checksum. Dùng báo cáo kiểm thử nguồn để xác nhận đủ khóa, số dòng và biên giao dịch ở quy mô Standard. [CLI Java source](../java/shoplake-source/README.md) |
| R4 · Recovery ingestion | Mô phỏng gián đoạn trước và sau commit trên k3d. Sáu event duy nhất, sáu object Raw khớp từng byte, checkpoint 100 → 100 → 102, replay giữ nguyên snapshot. [Kết quả recovery](shoplake-v2-r4-recovery.md) |
| R5 · Kubernetes và Airflow | K8s Job, image worker, cấu hình và bốn DAG đã có. Cổng runtime yêu cầu log Tiny đủ cho S01 → C102 → C101 → replay và reader đọc được đúng publication. [Triển khai k3d](shoplake-v2-k3d.md) |
| R6 · Quan sát và khôi phục | Lab khôi phục PostgreSQL và sáu object Raw vào scope riêng. Kiểm thử cục bộ bên dưới đã qua với `pg_dump`/`pg_restore` PostgreSQL 16.15 và archive báo cáo fixture tại W102. Nghiệm thu failover Iceberg, catalog, object storage và dashboard trên một môi trường khôi phục riêng còn mở. [Recovery](shoplake-v2-r4-recovery.md#restore-the-control-database-and-raw-objects) |
| R7 · Benchmark và cutover | Kiểm thử chuyển dashboard cục bộ đã qua. Cổng phát hành còn cần đối soát Standard, số đo normal và peak theo ngưỡng đề xuất, cùng diễn tập khôi phục từ backup của môi trường triển khai. [Quy trình benchmark](shoplake-v2-operations.md#nghiệm-thu-r7) |

## Chạy shadow và rollback cục bộ

Chạy bằng môi trường Python đã cài `shoplake`, pytest và dependency dashboard.

```powershell
python -m pytest -q tests/unit/test_v2_dashboard_cutover.py
```

Bài kiểm thử chạy ứng dụng Streamlit, bộ đọc publication V1 và bộ đọc publication V2. S3 và view PostgreSQL dùng fixture cục bộ. Hai bộ Tiny kiểm tra các giá trị tương ứng với từng fixture. Đối soát V2 dùng cùng sự kiện và checkpoint cho SQLite oracle và CSV ứng viên.

1. Đọc V1 với prefix gốc. Lưu run, thời gian công bố, checksum manifest và số liệu đã xác minh. Dùng thông tin này làm mốc để xác nhận rollback.
2. Chạy một dashboard shadow với `SCHEMA_PREFIX` V2, `SHOPLAKE_V2_DATASET_ID` và `SHOPLAKE_V2_READ_DSN` chỉ đọc. Bản công bố W100 phải còn hiển thị 250.000 VND khi W102 mới có object và con trỏ vẫn ở W100. Sau khi con trỏ tăng đến W102, dashboard đọc 150.000 VND và hai snapshot Gold đúng với manifest. Nếu snapshot trong manifest và view lệch nhau, dashboard báo lỗi.
3. Sau khi các cổng phát hành đạt, dùng cấu hình V2 đã thử nghiệm cho dashboard cần chuyển và khởi động tiến trình mới để làm sạch cache của bộ đọc. Xác nhận lại run, checkpoint, checksum và số liệu hai CSV trước khi chấp nhận kết quả.
4. Để rollback phần hiển thị, phục hồi toàn bộ cấu hình trước khi chuyển gồm prefix và nguồn kết nối, bỏ `SHOPLAKE_V2_DATASET_ID` và `SHOPLAKE_V2_READ_DSN`, rồi khởi động dashboard. Kiểm tra lại run và checksum V1 đã lưu. Hai con trỏ và các object báo cáo giữ nguyên trong cả lượt diễn tập. Nếu cần cho V1 tiêu thụ CDC do V2 sinh sau cutover, cần lập riêng đường tương thích nguồn.

## Kiểm định publication từ bản khôi phục

Sau khi khôi phục dump ops vào một database `restore_…` riêng, chỉ định bản backup local đã tạo với `backup_lab.py create --include-v2`. Lưu DSN chỉ đọc của database khôi phục trong biến môi trường `SHOPLAKE_TEST_RESTORE_DSN`. Dùng workspace không chia sẻ cho bản backup và spool.

```powershell
$env:SHOPLAKE_TEST_RESTORE_BACKUP = '<backup folder>'
$env:SHOPLAKE_TEST_RESTORE_DATASET = '<dataset-id>'
$env:SHOPLAKE_TEST_RESTORE_REPORTS_BUCKET = '<reports bucket in the backup>'
$env:SHOPLAKE_TEST_RESTORE_SCHEMA = '<v2 schema prefix>'
$env:SHOPLAKE_TEST_RESTORE_SOURCE = '<source spool or fixture folder>'
python -m pytest -q tests/integration/test_v2_publication_restore.py
```

Bài kiểm thử đọc view PostgreSQL trong transaction chỉ đọc, kiểm tra manifest và hai CSV từ file backup cục bộ rồi đối chiếu từng hàng với SQLite oracle tại checkpoint đã công bố. Bằng chứng gồm hash manifest, bộ snapshot Gold và nội dung hai báo cáo. Diễn tập cục bộ ngày 04/12/2026 dùng CSV fixture W102, một container PostgreSQL tạm và kết thúc sau khi bộ đọc xác nhận đủ cả hai báo cáo. Kết quả này xác nhận đường đọc báo cáo đã công bố từ bản dump và archive. Nghiệm thu phục hồi toàn bộ dịch vụ cần chạy thêm bước dựng warehouse, catalog và object storage từ backup, sau đó đọc lại publication trong môi trường đó.
