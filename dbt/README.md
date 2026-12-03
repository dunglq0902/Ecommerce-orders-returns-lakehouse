# Transformation bằng dbt

Project gồm 13 models và 61 data tests cho Trino/Iceberg. Bronze dùng đúng
schema trong [đặc tả §5.2](../TECHNICAL_SPECIFICATION.md); ingestion sở hữu bảng
`lakehouse.<prefix>_bronze.events`. Không có package dbt bên ngoài.

## Cài đặt và kiểm tra cú pháp

Tại thư mục gốc, PowerShell:

```powershell
python -m venv .venv-dbt
.\.venv-dbt\Scripts\python.exe -m pip install -r dbt/requirements.lock
Copy-Item dbt/profiles.yml.example dbt/profiles.yml
.\.venv-dbt\Scripts\python.exe -m dbt.cli.main parse --project-dir dbt --profiles-dir dbt --no-partial-parse
```

`requirements.txt` khóa Core 1.11.16 và adapter 1.10.6; `requirements.lock`
ghi dependency thực tế của môi trường Windows/Python 3.12.10 đã parse thành công.
`requirements-linux.lock` khóa môi trường Linux đã cài và kiểm tra trong image 0.2.0. `python -m dbt.cli.main`
tránh launcher `dbt.exe` bị Windows Application Control chặn trên máy hiện tại.
Parse không kết nối Trino và không chứng minh tích hợp engine/catalog.

Profile đọc `TRINO_HOST`, `TRINO_PORT`, `TRINO_CATALOG`, `TRINO_USER`,
`TRINO_HTTP_SCHEME`, `SCHEMA_PREFIX`; mặc định kết nối Trino trên localhost.
Pod/container phải dùng tên service. Trino REST catalog cần bật view endpoints
để lưu staging và intermediate views.

## Các cổng bắt buộc

Runner phải sở hữu run trong `ops.pipeline_runs` và chạy tuần tự, dừng ngay
khi mã thoát khác 0:

| Lệnh dbt | Mục đích |
|---|---|
| `run --select tag:staging` | Dedup event và payload đã chuyển kiểu; view mặc định hoặc table khi cấu hình |
| `test --select tag:premerge` | Kiểm tra toàn Bronze để không che xung đột khi dedup; bất biến và lịch sử status |
| `run --select tag:silver` | Một trạng thái có source_version cao nhất cho mỗi khóa |
| `test --select tag:quality` | Khóa/FK, parent chưa xóa, trạng thái, tiền và tổng lượng hoàn |
| `run --select tag:gold` | Gom hoàn theo dòng trước join; dựng lại cả hai bảng Gold |
| `test --select tag:gold_quality` | Grain, số đơn, tiền, tỷ lệ, audit và đối soát độc lập về Silver |

Mỗi lệnh dùng `--project-dir dbt --profiles-dir dbt` và cùng biến của run.
Không thay chuỗi trên bằng một `dbt run` hoặc `dbt build` toàn project: xung đột
Bronze phải được chặn trước khi bất kỳ Silver nào thay đổi.

`DBT_STAGING_MATERIALIZATION=table` dùng cho nghiệm thu một triệu đơn để tái sử dụng
kết quả dedup/giải mã. `stg_event_keys` xếp hạng định danh giao nhận trước khi
`stg_events` join lại payload; operator xếp hạng không giữ chuỗi JSON lớn.
Các bảng staging được dựng lại, cần thêm dung lượng storage.
Nó không biến các cổng chất lượng thành incremental. Target `prod` yêu cầu HTTPS
và `TRINO_PASSWORD`, với `cert: true` để xác minh chứng chỉ; target `dev` giữ cấu hình không auth của lab.

Gold bắt buộc có vars `pipeline_run_id` và `pipeline_started_at`, hoặc env
`RUN_ID` và `PIPELINE_STARTED_AT`. Timestamp phải lấy từ `ops.pipeline_runs.started_at`
của owner, không dùng thời gian hiện tại mỗi retry. Chạy Gold thiếu metadata bị
compiler error. Không đọc Gold để phục vụ người xem trước khi publish manifest.

`schema_prefix` đổi đích staging/Silver/Gold; `bronze_schema` có thể trỏ nguồn
Bronze riêng. Ví dụ audit rebuild dùng `schema_prefix: audit_run1`,
`bronze_schema: dev_bronze`. Không dùng full refresh vào bảng Silver dùng demo
time travel. Gold là table dựng lại; bản cũ của báo cáo vẫn được đọc qua `latest.json`.

Silver xét toàn bộ lịch sử, sắp theo source_version (không theo ngày nhận),
giữ tombstone, và loại version bằng/cũ hơn target khỏi **input MERGE**. Điều kiện
version không đặt trong `MERGE ON`, vì cách đó có thể tạo thêm dòng khóa cũ.
Iceberg không tự áp unique key; các data tests vẫn cần thiết.

## Kiểm thử SQL cục bộ

```powershell
.\.venv-dbt\Scripts\python.exe -m pip install -r dbt/requirements-test.txt
.\.venv-dbt\Scripts\python.exe -m pytest tests/unit/test_dbt_project.py -q
```

Harness thực thi SQL model/test sau khi SQLGlot dịch dialect sang DuckDB và
đối chiếu đáp án tính tay. Bao gồm fixture 200000→250000→150000, replay, event
conflict, version cũ, status history, nhiều dòng/nhiều khoản hoàn, over-refund,
tombstone, parent/FK, ngày Bangkok và mẫu số 0. Môi trường ingestion không có
dependency kiểm thử này sẽ skip module có chủ đích.

Đây là kiểm tra SQL và giá trị nghiệp vụ. Nó chưa xác nhận Trino MERGE, Iceberg
snapshot/time travel, REST view endpoints, persistence, hoặc triển khai Kubernetes.
Các kiểm tra tích hợp đó phải chạy trên stack thật trước nghiệm thu MVP.

Tài liệu API: [dbt-trino configs](https://docs.getdbt.com/reference/resource-configs/trino-configs),
[Trino profile](https://docs.getdbt.com/docs/local/connect-data-platform/trino-setup),
[Trino Iceberg](https://trino.io/docs/current/connector/iceberg.html).
