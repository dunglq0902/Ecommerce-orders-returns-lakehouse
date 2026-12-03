# Hạ tầng

compose.yaml triển khai PostgreSQL 16, SeaweedFS, Lakekeeper và Trino với volume bền và cổng loopback. docker/ có image ingestion, dbt, dashboard, Airflow riêng. scripts/bootstrap.py sinh secrets cục bộ, tạo buckets/warehouse và cấu hình kết nối; không ghi đè .env có sẵn.

`k3d.yaml` mô tả cluster `shoplake` gồm một server và hai agent. `scripts/k3d.ps1` triển khai platform và Airflow vào context `k3d-shoplake` bằng `k8s/platform.yaml` và `airflow/values.yaml`. PVC giữ PostgreSQL, SeaweedFS và log Airflow. Secrets/ConfigMaps được render trong .runtime/ (Git ignored).

Xem [hướng dẫn triển khai](../K3D_LAB.md). Kiểm tra YAML/Helm không thay thế chạy pod thực tế.
