# ShopLake V2 nghiệm thu phát hành

## Cổng R0–R7

| Cổng | Bằng chứng và phần cần xác nhận |
|---|---|
| R0 · Baseline V1 | Ba lần chạy Tiny trên k3d công bố cùng 10 dòng Bronze và 150.000 VND doanh thu thuần. Tổng thời gian từng lượt là 156,943 s, 130,344 s và 154,700 s. [Baseline k3d](shoplake-v2-k3d-baseline.md) |
| R1 · Java và Iceberg | Java ghi 10 dòng Tiny V1. Trino đọc lại event ID, payload và hash. Replay giữ nguyên ba snapshot. [Smoke test Java](shoplake-v2-k3d-baseline.md#r1--java--iceberg--trino) |
| R2 · Silver và Gold tăng dần | Bộ tích hợp Trino kiểm tra bootstrap, gap, hoàn tiền trễ, retry và version conflict trong namespace riêng. SQLite oracle xác nhận kết quả tại cùng W, 250.000 VND ở W100 và 150.000 VND ở W102. Chạy lại đối soát trên quy mô Pilot và Standard trước khi cutover. [Kiểm thử Silver](../dbt_v2/SILVER.md#live-acceptance) |
| R3 · Nguồn V2 | Standard sinh 5.110.000 dòng snapshot và 5.000.000 dòng CDC. Sinh lại với cùng seed khớp checksum của 405 tệp JSONL và byte của toàn bộ manifest. Tiny đã kiểm chứng producer restart trên SeaweedFS. [Nghiệm thu nguồn](shoplake-v2-source-validation.md) |
| R4 · Recovery ingestion | Mô phỏng gián đoạn trước và sau commit trên k3d. Sáu event duy nhất, sáu object Raw khớp từng byte, checkpoint 100 → 100 → 102, replay giữ nguyên snapshot. [Kết quả recovery](shoplake-v2-r4-recovery.md) |
| R5 · Kubernetes và Airflow | Job k3d `v2-r5-tiny-6c11845c8f` kiểm chứng S01 → C102 → C101 → replay và reader đọc được đúng publication tại W102. Image worker, cấu hình và bốn DAG đã có. [Triển khai k3d](shoplake-v2-k3d.md) |
| R6 · Quan sát và khôi phục | Khôi phục PostgreSQL và sáu object Raw đã qua. Diễn tập bên dưới đối chiếu publication W102 khôi phục với SQLite oracle. Một lượt khác dựng lại Silver và Gold từ Raw trong database và namespace mới, rồi kiểm tra con trỏ giữ nguyên qua compaction. Nghiệm thu failover toàn bộ môi trường còn mở. [Recovery](shoplake-v2-r4-recovery.md#restore-the-control-database-and-raw-objects) |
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

Bài kiểm thử đọc view PostgreSQL trong transaction chỉ đọc, kiểm tra manifest và hai CSV từ file backup cục bộ rồi đối chiếu từng hàng với SQLite oracle tại checkpoint đã công bố.

Ngày 04/12/2026, diễn tập có hai lượt. Lượt đầu dùng CSV fixture W102 và thực hiện `pg_dump`/`pg_restore` trong PostgreSQL 16.15 tạm. Lượt thứ hai lấy ba object thật từ SeaweedFS và dump schema `shoplake_v2` của database lab `shoplake_r5_live` sau khi Job Tiny hoàn tất. Hai lượt đều qua bộ đọc và đối soát cả hai báo cáo. Lượt k3d khôi phục vào database riêng `restore_r6_publication` rồi dừng container tạm sau kiểm thử. Con trỏ publication ở database nguồn khớp trước và sau khi lấy bản sao.

| Dữ liệu kiểm chứng từ publication k3d | Giá trị |
|---|---|
| Dataset và run | `shoplake-tiny-v2` · `r5_refund` |
| Namespace và checkpoint | `v2_tiny_r5_live` · 102 |
| Manifest SHA-256 | `9091ef262c8baf5bab7c26530c22f60fa938eba96ab0bf5fd51ad3dfe2a008cf` |
| Gold daily và product snapshot ID | `200597722354432893` · `6723401330646888449` |
| Doanh số gộp, hoàn và thuần | 250.000 VND · 100.000 VND · 150.000 VND |

Nghiệm thu phục hồi toàn bộ dịch vụ cần dựng warehouse, catalog và object storage từ backup, sau đó đọc lại publication trong môi trường đó.

## Dựng lại Tiny từ Raw

Image `shoplake-v2-worker:integrated-667fd3b` chạy migration ràng buộc dataset với prefix và phục hồi ba batch đã xác nhận sang landing prefix riêng. Hai Job sau dựng Bronze, Silver và Gold trong database `shoplake_replay_667fd3b`, prefix `v2_replay_667fd3b`. Hai lượt công bố lần lượt ở W=100 và W=102. Registry có đúng sáu event và không còn writer owner sau khi chạy.

| Job k3d | Kết quả |
|---|---|
| `shoplake-v2-restore-landing-2xgts` | Phục hồi ba batch từ Raw |
| `shoplake-v2-bootstrap-qb7t9` | Dựng mới và công bố W=100 |
| `shoplake-v2-cycle-zmgl2` | Công bố W=102 từ CDC cùng bộ nguồn |
| `shoplake-v2-replay-verify-pzbm4` | Cả hai báo cáo có doanh thu thuần 150.000 VND. Compaction giữ đúng publication và hai snapshot đã ghim. |
| `shoplake-v2-lag-smoke-tkljv` | Công cụ đo đọc đủ hai event CDC, backlog bằng 0. p95 từ lúc manifest landing đến publication là 93,258 giây trong lượt Tiny. |

Lượt đo Tiny kiểm chứng đường thu thập số liệu. Các bài tải normal và peak vẫn dùng tốc độ và thời lượng của quy trình R7.
