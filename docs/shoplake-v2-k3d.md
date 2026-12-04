# Chạy ShopLake V2 trên k3d

V2 dùng các dịch vụ của namespace `shoplake`. Worker nhận endpoint từ `shoplake-config`, thông tin kết nối từ `shoplake-secrets` và cấu hình V2 từ `shoplake-v2-worker`. Mỗi dataset cần tên và schema prefix riêng. Ví dụ dưới đây dùng dataset `shoplake-tiny-v2`, prefix `v2_tiny` và PostgreSQL schema `shoplake_v2`.

## Build image và chuẩn bị cụm

Chạy PowerShell từ gốc repo. Cần cụm v1 đã bootstrap PostgreSQL, SeaweedFS, Lakekeeper và Trino, cùng Docker và `kubectl`.

```powershell
k3d cluster start shoplake
docker build -f infra/docker/v2-worker.Dockerfile -t shoplake-v2-worker:0.1.0 .
docker build -f infra/docker/v2-airflow.Dockerfile -t shoplake-v2-airflow:2.11.2 .
k3d image import -c shoplake shoplake-v2-worker:0.1.0 shoplake-v2-airflow:2.11.2
kubectl --context k3d-shoplake apply -f infra/k8s/v2/worker-config.yaml
```

Nếu chưa có base `shoplake-airflow:2.11.2`, build từ `infra/docker/airflow.Dockerfile`. Image Airflow V2 bổ sung bốn DAG V2 vào image Airflow đã có hai DAG v1. Worker chứa Java CLI ở `/app/v2.jar`, dbt ở `/opt/dbt/bin/dbt`, project và profile ở `/app/dbt_v2`, và migration ở `/app/infra/postgres/migrations`.

## Bootstrap và incremental với Kubernetes Job

Dùng công cụ nguồn để đưa dữ liệu vào landing S3. Tại prefix ví dụ, đặt tệp JSONL và manifest của lô snapshot cùng cấp. Ghi manifest sau dữ liệu. Hợp đồng của từng batch dùng tên `<batch_id>.manifest.json`.

```powershell
$dataset = "shoplake-tiny-v2"
$prefix = "v2_tiny"
$landing = "s3://raw/v2/landing/shoplake-tiny-v2/"
python infra/scripts/render_v2_job.py bootstrap --dataset $dataset --schema-prefix $prefix `
  --landing-prefix $landing --run-key r_tiny_bootstrap --snapshot-id H100 `
  --high-watermark 100 --snapshot-rows 4 |
  kubectl --context k3d-shoplake create -f -
```

Lấy `dataset`, `snapshot-id`, `high-watermark` và `snapshot-rows` theo snapshot đang vận hành. Hai init container chạy migration rồi đăng ký snapshot. Container chính ghi Bronze, xử lý checkpoint đủ điều kiện và công bố báo cáo. Tìm Job vừa tạo và kiểm tra log của từng giai đoạn.

```powershell
kubectl --context k3d-shoplake -n shoplake get jobs -l app=shoplake-v2-worker
kubectl --context k3d-shoplake -n shoplake logs job/<job-name> -c cycle
```

Chạy thêm một lượt sau khi có dữ liệu CDC mới. Mỗi cửa sổ mới dùng một `run-key`. Dùng lại run key gốc khi phục hồi một cửa sổ đã đóng băng. Nếu runtime giữ ownership sau lỗi, kiểm tra pod và các truy vấn Trino trước khi chạy `clear-stopped-writer` với token được ghi trong log.

```powershell
python infra/scripts/render_v2_job.py cycle --dataset $dataset --schema-prefix $prefix `
  --landing-prefix $landing --run-key r_tiny_incremental |
  kubectl --context k3d-shoplake create -f -
```

Để xem spec đã render mà chưa tạo Job, thay `create -f -` bằng `create --dry-run=server -f -`. Nếu lab dùng database control riêng, truyền `--ops-secret <secret-name>` với key `OPS_POSTGRES_DSN` cho tất cả Job của dataset. Worker có giới hạn 1 CPU và 1 GiB RAM. JVM dùng tối đa 35% memory limit làm heap và dbt chạy một thread. Trên lab Docker cấp khoảng 7,6 GiB, chạy Tiny theo từng Job nối tiếp. Dùng `--batch-limit` từ 1 đến 4 để điều chỉnh lượng nguồn mỗi lượt. Profile Standard cần phép đo tài nguyên riêng.

## Điều phối bằng Airflow

Dùng release Airflow hiện có với cùng chart 1.22.0. Khi không còn DAG run đang hoạt động, tạo pool V2 và áp dụng overlay. `$airflowChart` là đường dẫn đến tarball chart 1.22.0 hoặc tên chart trong repo Helm đã cấu hình.

```powershell
kubectl --context k3d-shoplake -n shoplake exec statefulset/airflow-scheduler -c scheduler -- `
  airflow pools set shoplake-v2 1 "One ShopLake V2 worker"
helm --kube-context k3d-shoplake -n shoplake upgrade airflow $airflowChart --version 1.22.0 `
  --reuse-values -f infra/airflow/v2/values.yaml --atomic --timeout 10m
```

| DAG | Cách chạy |
|---|---|
| `shoplake_v2_bootstrap` | Điền metadata snapshot và landing prefix. Chuỗi task là migrate → đăng ký snapshot → cycle. |
| `shoplake_v2_incremental` | Chạy thủ công trong lab hoặc bật lịch UTC 5 phút sau khi chốt dataset, schema và landing prefix trong overlay. |
| `shoplake_v2_replay` | Điền run key gốc và cùng scope để resume cửa sổ đã đóng băng. |
| `shoplake_v2_maintenance` | Đọc trạng thái của dataset theo yêu cầu. |

Các DAG mới được tạo ở trạng thái pause. Pool V2 giữ một worker slot cho bootstrap, incremental, replay và maintenance. PostgreSQL giữ ownership của warehouse xuyên suốt cycle. Job chạy trực tiếp trên Kubernetes có thể cạnh tranh với DAG nên thực hiện từng đường tại một thời điểm. Khi dùng database control riêng, đặt `SHOPLAKE_V2_OPS_SECRET` trỏ đến cùng Secret đã truyền cho Job.

Khi nguồn chạy với spool PVC, truyền `--spool-pvc <claim-name>` cho Job hoặc đặt `SHOPLAKE_V2_SPOOL_PVC` trong overlay với cùng claim. Container cycle mount claim tại `/spool` và chuyển ack ở `/spool/<dataset>/acks` cho producer. Với local-path PVC, đặt nguồn và worker trên node của volume.

## Kiểm tra DAG trong image

```powershell
$check = (Resolve-Path infra/scripts/check_v2_dags.py).Path
docker run --rm -v "${check}:/tmp/check_v2_dags.py:ro" --entrypoint python `
  shoplake-v2-airflow:2.11.2 /tmp/check_v2_dags.py
```
