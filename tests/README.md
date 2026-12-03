# Kiểm thử

Từ gốc repository:

```powershell
.\.venv\Scripts\python.exe -m pytest -q
.\.venv\Scripts\python.exe -m pytest infra/tests -q
.\.venv-dbt\Scripts\python.exe -m pytest tests/unit/test_dbt_project.py -q
.\.venv-dashboard\Scripts\python.exe -m pytest tests/unit/test_dashboard.py -q
```

- unit/: cấu hình/contracts/generator/CLI; fault injection Bronze và publish dùng test doubles.
- test_acceptance.py, reference.py: oracle Python độc lập; fixture tính tay và bộ sinh 10.000 đơn.
- unit/test_dbt_project.py: SQL model/test dịch Trino → DuckDB qua SQLGlot; dependencies trong dbt/requirements-test.txt.
- infra/tests/: YAML, persistence, secret preservation, DAG wiring offline.
- unit/test_discovery.py và infra/tests/test_task_driver.py: chọn ngày UTC, tách prefix S3, từ chối manifest lỗi trước khi mở owner.
- unit/test_dashboard.py: Streamlit AppTest, số liệu/bộ lọc và báo cáo lỗi; cần môi trường dashboard riêng.
- unit/test_enterprise.py và disk_reference.py: profile doanh nghiệp, phân phối SKU, giới hạn lô, oracle SQLite theo cohort; đối chiếu với oracle trong RAM trên bộ nhỏ.
- unit/test_production.py, test_scheduled.py: cấu hình production từ chối kết nối không bảo mật, health, giới hạn nguồn và retry qua ngày/khác múi giờ.
- infra/tests/test_backup.py: checksum và từ chối đường dẫn thoát thư mục backup.
- integration/test_stack.py: PostgreSQL/S3/PyIceberg/Trino/dbt thật; mặc định skip.

Sau khi dịch vụ và profile dbt sẵn sàng:

```powershell
$env:SHOPLAKE_INTEGRATION = "1"
$env:SHOPLAKE_ENV_FILE = ".env"
.\.venv\Scripts\python.exe -m pytest tests/integration -v -s
```

Đặt thêm SHOPLAKE_SCALE_INTEGRATION=1 để chạy 10.000 đơn trên stack thật. Tests tạo namespace riêng và giữ dữ liệu; không reset dev hoặc tự giải phóng run lỗi. Dùng run ID in đầu log để phục hồi theo runbook.

Expected nằm trong fixtures/expected.json, độc lập với production SQL. Pass offline không chứng minh catalog/MERGE/snapshot/Airflow/Kubernetes hoạt động. Bằng chứng nằm trong evidence/ (Git ignored).

Bộ 100.000 đơn / 90 ngày có công cụ `python -m tests.scale_acceptance` để sinh và đo RAM, chuẩn bị oracle độc lập, rồi kiểm chứng báo cáo đang công bố. Dùng `tests.scale_acceptance` để đối soát kết quả sau replay và rebuild. Bộ này chạy chủ động, không tăng tải của mỗi lần unit test.
