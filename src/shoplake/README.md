# Python package

| Module | Trách nhiệm |
|---|---|
| config | Cấu hình bất biến, validate env, che credential |
| contracts, hashing, generator | Full-state events, manifest, hash, dữ liệu tái lập |
| object_store | S3, immutable put, manifest local/S3 |
| ops | PostgreSQL owner/audit, unique RUNNING, advisory lock |
| bronze | PyIceberg commit, đối soát dữ liệu thực khi retry |
| pipeline | Các cổng dbt và publish theo thứ tự |
| reports | CSV ổn định, manifest, con trỏ atomic và reader |
| audit | Rebuild comparison, Silver time travel |
| cli, __main__ | Argparse dùng chung host/container/KPO |

SQL thuộc dbt/, lịch thuộc dags/, giao diện thuộc dashboard/. Không kết nối dịch vụ khi chỉ import package. Xem [hướng dẫn chẩn đoán](../../K3D_LAB.md#chan-doan).
