# ShopLake nghiệm thu phát hành

## Cổng R0–R7

Các tài liệu nghiệm thu dùng tên hiện tại cho dataset, schema, image và Job. Khi tra cứu lần chạy cũ, dùng commit, thời điểm chạy hoặc checksum gốc vì tên trong log có thể khác.

| Cổng | Bằng chứng và phần cần xác nhận |
|---|---|
| R0 · Mốc so sánh V1 | Tag `shoplake-v1-baseline` giữ mã V1. Ba lượt Tiny trên k3d đều có 10 dòng Bronze và doanh thu thuần 150.000 VND. |
| R1 · Java và Iceberg | Trino đọc đủ 10 dòng của fixture V1. Replay giữ nguyên ba snapshot. Xem điều kiện và số đo R0–R1 bằng `git grep -n . 147b0ff -- 'docs/*k3d-baseline.md'`. |
| R2 · Silver và Gold tăng dần | Bộ tích hợp Trino kiểm tra bootstrap, gap, hoàn tiền trễ, retry và version conflict. Development đã chạy đầu cuối với 101.100 dòng Bronze và hai CSV Gold khớp SQLite tại W=50.000. [Kiểm thử Silver](../dbt/SILVER.md#live-acceptance) · [Nghiệm thu Development](shoplake-scale-acceptance.md#measured-results) |
| R3 · Nguồn | Standard sinh 5.110.000 dòng snapshot và 5.000.000 dòng CDC. Sinh lại với cùng seed khớp checksum của 405 tệp JSONL và byte của toàn bộ manifest. Tiny đã kiểm chứng producer restart trên SeaweedFS. [Nghiệm thu nguồn](shoplake-source-validation.md) |
| R4 · Recovery ingestion | Mô phỏng gián đoạn trước và sau commit trên k3d. Sáu event duy nhất, sáu object Raw khớp từng byte, checkpoint 100 → 100 → 102, replay giữ nguyên snapshot. [Kết quả recovery](shoplake-r4-recovery.md) |
| R5 · Kubernetes và Airflow | Job k3d `r5-tiny-6c11845c8f` kiểm chứng S01 → C102 → C101 → replay và reader đọc được đúng publication tại W102. Image worker, cấu hình và bốn DAG đã có. [Triển khai k3d](shoplake-k3d.md) |
| R6 · Quan sát và khôi phục | Failover Tiny đạt trên stack Compose mới. Hai database và 152 object được phục hồi từ backup. Lakekeeper và Trino đọc đúng các snapshot Bronze và Gold gốc, và cả hai CSV ở W102 đối soát được với oracle. [Biên bản failover](shoplake-failover.md) |
| R7 · Benchmark và cutover | Kiểm thử dashboard cục bộ đã qua. SQLite oracle đã xử lý đủ 10,11 triệu bản ghi Standard tại W=5.000.000. Cổng phát hành còn cần đối soát kết quả với pipeline Standard trực tuyến và số đo normal/peak theo ngưỡng đề xuất. [Nghiệm thu Standard](shoplake-scale-acceptance.md) · [Đo tải](shoplake-load-validation.md) |

## Điều kiện chuyển dashboard

Giữ riêng namespace, prefix lưu trữ, checkpoint và con trỏ báo cáo của từng phiên bản. So sánh hai lần chạy trên cùng dữ liệu và cùng checkpoint. Với bộ nguồn riêng của ShopLake, đối chiếu cả hai CSV với SQLite oracle tại đúng checkpoint đã công bố.

Chỉ chuyển dashboard sau khi đạt [các tiêu chí R7](shoplake-operations.md#nghiệm-thu-r7). Giữ cấu hình đọc và bản công bố trước đó để có thể chuyển lại. Khi quay về báo cáo cũ, xác nhận thời điểm dữ liệu với người dùng. Việc đổi con trỏ đọc không chuyển các sự kiện mới của ShopLake sang V1.

## Kiểm tra dashboard

```powershell
python -m pytest -q tests/unit/test_dashboard_cutover.py
```

Bài kiểm thử chạy Streamlit với hai publication W100 và W102. Dashboard đổi số liệu sau khi con trỏ PostgreSQL đổi và báo lỗi nếu snapshot trong manifest lệch với con trỏ.

## Kiểm định publication từ bản khôi phục

Sau khi khôi phục dump ops vào một database `restore_…` riêng, chỉ định bản backup local đã tạo với `backup_lab.py create`. Lưu DSN chỉ đọc của database khôi phục trong biến môi trường `SHOPLAKE_TEST_RESTORE_DSN`. Dùng workspace không chia sẻ cho bản backup và spool.

```powershell
$env:SHOPLAKE_TEST_RESTORE_BACKUP = '<backup folder>'
$env:SHOPLAKE_TEST_RESTORE_DATASET = '<dataset-id>'
$env:SHOPLAKE_TEST_RESTORE_REPORTS_BUCKET = '<reports bucket in the backup>'
$env:SHOPLAKE_TEST_RESTORE_SCHEMA = '<schema prefix>'
$env:SHOPLAKE_TEST_RESTORE_SOURCE = '<source spool or fixture folder>'
python -m pytest -q tests/integration/test_publication_restore.py
```

Bài kiểm thử đọc view PostgreSQL trong transaction chỉ đọc, kiểm tra manifest và hai CSV từ file backup cục bộ rồi đối chiếu từng hàng với SQLite oracle tại checkpoint đã công bố.

Ngày 04/12/2026, diễn tập có hai lượt. Lượt đầu dùng CSV fixture W102 và thực hiện `pg_dump`/`pg_restore` trong PostgreSQL 16.15 tạm. Lượt thứ hai lấy ba object thật từ SeaweedFS và dump schema `shoplake` của database lab `shoplake_r5_live` sau khi Job Tiny hoàn tất. Hai lượt đều qua bộ đọc và đối soát cả hai báo cáo. Lượt k3d khôi phục vào database riêng `restore_r6_publication` rồi dừng container tạm sau kiểm thử. Con trỏ publication ở database nguồn khớp trước và sau khi lấy bản sao.

| Dữ liệu kiểm chứng từ publication k3d | Giá trị |
|---|---|
| Dataset và run | `shoplake-tiny` · `r5_refund` |
| Namespace và checkpoint | `tiny_r5_live` · 102 |
| Manifest SHA-256 | `9091ef262c8baf5bab7c26530c22f60fa938eba96ab0bf5fd51ad3dfe2a008cf` |
| Gold daily và product snapshot ID | `200597722354432893` · `6723401330646888449` |
| Doanh số gộp, hoàn và thuần | 250.000 VND · 100.000 VND · 150.000 VND |

Xem [diễn tập failover](shoplake-failover.md) để kiểm tra cả catalog, warehouse và object storage.

## Dựng lại Tiny từ Raw

Image `shoplake-worker:integrated-667fd3b` chạy migration ràng buộc dataset với prefix và phục hồi ba batch đã xác nhận sang landing prefix riêng. Hai Job sau dựng Bronze, Silver và Gold trong database `shoplake_replay_667fd3b`, prefix `replay_667fd3b`. Hai lượt công bố lần lượt ở W=100 và W=102. Registry có đúng sáu event và không còn writer owner sau khi chạy.

| Job k3d | Kết quả |
|---|---|
| `shoplake-restore-landing-2xgts` | Phục hồi ba batch từ Raw |
| `shoplake-bootstrap-qb7t9` | Dựng mới và công bố W=100 |
| `shoplake-cycle-zmgl2` | Công bố W=102 từ CDC cùng bộ nguồn |
| `shoplake-replay-verify-pzbm4` | Cả hai báo cáo có doanh thu thuần 150.000 VND. Compaction giữ đúng publication và hai snapshot đã ghim. |
| `shoplake-lag-smoke-tkljv` | Công cụ đo đọc đủ hai event CDC, backlog bằng 0. p95 từ lúc manifest landing đến publication là 93,258 giây trong lượt Tiny. |

Lượt đo Tiny kiểm chứng đường thu thập số liệu. Các bài tải normal và peak vẫn dùng tốc độ và thời lượng của quy trình R7.
