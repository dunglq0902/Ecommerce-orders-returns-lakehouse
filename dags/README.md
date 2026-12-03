# Airflow 2.11.2

shoplake_daily và shoplake_replay dùng factory chung: ingest → transform → publish bằng KubernetesPodOperator. ID owner ổn định qua retry; PostgreSQL chặn chạy chồng toàn warehouse. Ngày không có nguồn exit 99 và skip downstream.

Daily dùng CronDataIntervalTimetable, chọn ngày received_at UTC trước đó lúc 02:00 UTC; replay nhận input/start_date/end_date và schema_prefix. Nguồn chỉ là manifest và JSONL trên S3; không đưa dataset vào XCom. Upload bằng CLI upload-source.

Chỉ publish thành công mới đóng SUCCEEDED. Khi hết retry, kiểm tra không còn writer pod rồi mới đóng FAILED; cleanup không biến DAG lỗi thành thành công. Xem [hướng dẫn chẩn đoán](../K3D_LAB.md#chan-doan) cho recovery sau promote.

Hai tham số lab `fail_after_commit_once` và `fail_after_publish_once` mặc định false. Bật trong namespace kiểm thử để gây lỗi ở lần thử đầu, rồi xác minh retry giữ nguyên run/batch/report. Hook publish đặt lỗi sau promote; lần 2 chỉ verify/finalize nếu manifest đã tồn tại.

`infra/scripts/check_dags.py` chạy trong image Airflow thật để kiểm tra DagBag, serialization, lịch UTC và template retry. Không import Airflow vào môi trường ingestion trên host.
