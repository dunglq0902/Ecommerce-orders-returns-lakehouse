# Chạy ShopLake trên k3d

## Demo độc lập trên Windows

Dùng PowerShell 7.4 trở lên tại thư mục gốc. Cần Docker Desktop ở chế độ Linux containers, Python 3.12, k3d, kubectl và Helm. Dành khoảng 8 GiB cho Docker. Cần mạng để tải các image và chart. Để trống cổng 16443, 18333 và 18181. Không cần sao chép file `.env` từ lab cũ.

Trên checkout mới, chạy các lệnh sau một lần. Nếu đã có môi trường Python theo README, chỉ cần lệnh cuối.

```powershell
py -3.12 -m venv .venv
./.venv/Scripts/python.exe -m pip install -e ".[dev]"
./infra/scripts/demo.ps1 all
```

Lệnh tạo cụm một node `shoplake-demo`, build và import ba image, khởi tạo storage, catalog, PostgreSQL và Airflow, rồi chạy dữ liệu Tiny. Thư mục riêng `infra/.runtime/shoplake-demo/` chứa kubeconfig và thông tin xác thực. Giữ riêng tư toàn bộ thư mục này. Lệnh dừng nếu cụm hoặc thư mục đã tồn tại. Không dùng các lệnh dành cho cụm `shoplake` bên dưới với bản demo.

### Xem bản demo đã tạo

```powershell
./infra/scripts/demo.ps1 verify
kubectl --kubeconfig infra/.runtime/shoplake-demo/kubeconfig.yaml -n shoplake port-forward svc/dashboard 18501:8501
```

Trong cửa sổ PowerShell thứ hai, chạy lệnh sau.

```powershell
kubectl --kubeconfig infra/.runtime/shoplake-demo/kubeconfig.yaml -n shoplake port-forward svc/airflow-webserver 18081:8080
```

Mở [dashboard](http://127.0.0.1:18501) và [Airflow](http://127.0.0.1:18081). Mật khẩu tài khoản `admin` nằm trong `infra/.runtime/shoplake-demo/infra/.runtime/airflow-auth.json`. Không quay thông tin đăng nhập. Nhấn Ctrl+C để dừng từng port-forward.

### Quay từng giai đoạn trên máy mới

Để quay quá trình xử lý, chạy từng lệnh dưới đây **thay cho** `all`. Đợi mỗi lệnh thành công. Nếu một bước bị gián đoạn, kiểm tra pod, Job và DAG run trước khi tiếp tục. Không tạo lại Job đã hoàn tất.

```powershell
./infra/scripts/demo.ps1 create
./infra/scripts/demo.ps1 images
./infra/scripts/demo.ps1 platform
./infra/scripts/demo_airflow.ps1 install
./infra/scripts/demo.ps1 snapshot
./infra/scripts/demo_airflow.ps1 bootstrap
./infra/scripts/demo.ps1 dashboard
./infra/scripts/demo.ps1 history
./infra/scripts/demo_airflow.ps1 incremental
./infra/scripts/demo.ps1 verify
```

Snapshot có 23 dòng tại H0. Sau khi xem báo cáo đầu tiên, nạp 10 sự kiện CDC, chờ checkpoint 10 rồi chọn **Làm mới báo cáo**. Airflow giữ lịch 5 phút, chạy một worker và tạm dừng DAG sau lượt kiểm tra. Bước `verify` đối chiếu hai CSV với SQLite từ dữ liệu landing và kiểm tra cả hai bảng Streamlit. Bản Tiny không đo hiệu năng Standard.

Dùng `k3d cluster stop shoplake-demo` và `k3d cluster start shoplake-demo` để giữ dữ liệu giữa các buổi quay. Lệnh `verify` có thể chạy lại sau khi các dịch vụ sẵn sàng.

### Kiểm tra khả năng dựng lại

Nếu cần giữ nguyên demo, dùng cụm thử riêng trên cổng API 16444. Trên laptop 16 GiB chỉ chạy một cụm mỗi lần. Khi chưa có cụm thử hoặc thư mục runtime của nó, chạy từ gốc dự án.

```powershell
k3d cluster stop shoplake-demo
./infra/scripts/demo.ps1 all -Rehearsal
./infra/scripts/demo.ps1 verify -Rehearsal
k3d cluster stop shoplake-rehearsal
k3d cluster start shoplake-demo
```

Cờ `-Rehearsal` dùng `shoplake-rehearsal`, kubeconfig riêng trong `infra/.runtime/shoplake-rehearsal/` và các PVC mới. Không có bước tự xóa cụm hay tái sử dụng thông tin xác thực. Sau khi máy khởi động lại, kiểm tra `kubectl --kubeconfig infra/.runtime/shoplake-demo/kubeconfig.yaml -n shoplake get pods` trước khi mở lại hai port-forward.

## Lab shoplake đã có sẵn

ShopLake dùng các dịch vụ của namespace `shoplake`. Worker nhận endpoint từ `shoplake-config`, thông tin kết nối từ `shoplake-secrets` và cấu hình từ `shoplake-worker`. Mỗi dataset cần tên và schema prefix riêng. Ví dụ dưới đây dùng dataset `shoplake-tiny`, prefix `tiny` và PostgreSQL schema `shoplake`.

## Build image và chuẩn bị cụm

Chạy PowerShell từ gốc repo. Cần cụm đã bootstrap PostgreSQL, SeaweedFS, Lakekeeper và Trino, cùng Docker và `kubectl`.

```powershell
k3d cluster start shoplake
./infra/scripts/k3d.ps1 images
kubectl --context k3d-shoplake apply -f infra/k8s/worker-config.yaml
```

Image Airflow đóng gói bốn DAG ShopLake. Worker chứa Java CLI ở `/app/shoplake.jar`, dbt ở `/opt/dbt/bin/dbt`, project và profile ở `/app/dbt`, và migration ở `/app/infra/postgres/migrations`.

## Bootstrap và incremental với Kubernetes Job

Ví dụ dùng [fixture S01](../fixtures/README.md) với 4 dòng tại H=100. Profile Tiny của [Java generator](../java/shoplake-source/README.md) có 23 dòng tại H=0 theo mặc định. Khi dùng generator, thay metadata theo manifest và chọn dataset riêng. Tại prefix ví dụ, đặt tệp JSONL và manifest của lô snapshot cùng cấp. Ghi manifest sau dữ liệu. Hợp đồng của từng batch dùng tên `<batch_id>.manifest.json`.

```powershell
$dataset = "shoplake-tiny"
$prefix = "tiny"
$landing = "s3://raw/landing/shoplake-tiny/"
python infra/scripts/render_job.py bootstrap --dataset $dataset --schema-prefix $prefix `
  --landing-prefix $landing --run-key r_tiny_bootstrap --snapshot-id H100 `
  --high-watermark 100 --snapshot-rows 4 |
  kubectl --context k3d-shoplake create -f -
```

Lấy `dataset`, `snapshot-id`, `high-watermark` và `snapshot-rows` theo snapshot đang vận hành. Hai init container chạy migration rồi đăng ký snapshot. Container chính ghi Bronze, xử lý checkpoint đủ điều kiện và công bố báo cáo. Tìm Job vừa tạo và kiểm tra log của từng giai đoạn.

```powershell
kubectl --context k3d-shoplake -n shoplake get jobs -l app=shoplake-worker
kubectl --context k3d-shoplake -n shoplake logs job/<job-name> -c cycle
```

Chạy thêm một lượt sau khi có dữ liệu CDC mới. Mỗi cửa sổ mới dùng một `run-key`. Dùng lại run key gốc khi phục hồi một cửa sổ đã đóng băng. Nếu runtime giữ ownership sau lỗi, kiểm tra pod và các truy vấn Trino trước khi chạy `clear-stopped-writer` với token được ghi trong log.

```powershell
python infra/scripts/render_job.py cycle --dataset $dataset --schema-prefix $prefix `
  --landing-prefix $landing --run-key r_tiny_incremental |
  kubectl --context k3d-shoplake create -f -
```

Để xem spec đã render mà chưa tạo Job, thay `create -f -` bằng `create --dry-run=server -f -`. Nếu lab dùng database control riêng, truyền `--ops-secret <secret-name>` với key `OPS_POSTGRES_DSN` cho tất cả Job của dataset. Worker có giới hạn 1 CPU và 1 GiB RAM. JVM dùng tối đa 35% memory limit làm heap và dbt chạy một thread. Trên lab Docker cấp khoảng 7,6 GiB, chạy Tiny theo từng Job nối tiếp. `--batch-limit` điều chỉnh số manifest mỗi commit group. Mỗi group có tối đa 25.000 dòng và 64 MiB. `--group-limit` điều chỉnh số group trước khi chạy dbt. `--checkpoint-window` thay đổi kích thước cửa sổ CDC mục tiêu và giữ ranh giới transaction. Profile Standard cần phép đo tài nguyên riêng.

## Điều phối bằng Airflow

Sau khi chuẩn bị platform và image, kiểm tra không có DAG run đang hoạt động. Script cài hoặc nâng cấp Airflow bằng Helm chart 1.22.0 với cấu hình nền và overlay, rồi tạo pool một slot.

```powershell
./infra/scripts/k3d.ps1 airflow
```

| DAG | Cách chạy |
|---|---|
| `shoplake_bootstrap` | Điền metadata snapshot và landing prefix. Chuỗi task là migrate → đăng ký snapshot → cycle. |
| `shoplake_incremental` | Chạy thủ công trong lab hoặc bật lịch UTC 5 phút sau khi chốt dataset, schema và landing prefix trong overlay. |
| `shoplake_replay` | Điền run key gốc và cùng scope để resume cửa sổ đã đóng băng. |
| `shoplake_maintenance` | Đọc trạng thái của dataset theo yêu cầu. |

Các DAG mới được tạo ở trạng thái pause. Pool shoplake giữ một worker slot cho bootstrap, incremental, replay và maintenance. PostgreSQL giữ ownership của warehouse xuyên suốt cycle. Job chạy trực tiếp trên Kubernetes có thể cạnh tranh với DAG nên thực hiện từng đường tại một thời điểm. Khi dùng database control riêng, đặt `SHOPLAKE_OPS_SECRET` trỏ đến cùng Secret đã truyền cho Job.

Khi nguồn chạy với spool PVC, truyền `--spool-pvc <claim-name>` cho Job hoặc đặt `SHOPLAKE_SPOOL_PVC` trong overlay với cùng claim. Container cycle mount claim tại `/spool` và chuyển ack ở `/spool/<dataset>/acks` cho producer. Với local-path PVC, đặt nguồn và worker trên node của volume.

## Dashboard

Đặt [cấu hình dashboard](../dashboard/README.md#kubernetes) theo dataset và schema của Job hoặc DAG. Manifest dashboard mặc định dùng `lab`, còn ví dụ này dùng `tiny`.

## Kiểm tra DAG trong image

```powershell
$check = (Resolve-Path infra/scripts/check_dags.py).Path
docker run --rm -v "${check}:/tmp/check_dags.py:ro" --entrypoint python `
  shoplake-airflow:2.11.2 /tmp/check_dags.py
```

## Nghiệm thu publication Tiny

Chạy `infra/scripts/k3d_publication_smoke.py` với image có trong k3d, database control riêng qua `--ops-secret` và dataset, schema, landing prefix riêng. Job kiểm tra `S01`, giao `C102` khi `C101` còn thiếu, sau đó bù `C101`. Reader xác minh manifest và checksum của cả hai CSV ở từng bước. Replay run bootstrap và run incremental phải giữ nguyên bản công bố cuối.

```powershell
python infra/scripts/k3d_publication_smoke.py --image shoplake-worker:0.1.0 `
  --dataset shoplake-publication-check --schema-prefix publication_check `
  --landing s3://raw/landing/publication-check/ --ops-secret shoplake-test-ops `
  --run-prefix publication_check
```

Để diễn tập khôi phục, `--resume-gold` dùng batch `S01` đã nạp và cửa sổ Tiny giữ ở `GOLD_APPLIED` tại W=100. Trước khi chạy, xác minh Pod cũ đã dừng, không còn truy vấn Trino hoặc commit chưa xác định và giải phóng đúng owner token bằng runtime. Dùng cùng dataset, schema, landing prefix và phần đầu run key cũ. Job xác minh hai snapshot Gold đã chốt vẫn giữ nguyên sau khi công bố.

### Kết quả trên k3d ngày 04/12/2026

Job `r5-tiny-6c11845c8f` hoàn tất trong 82 giây trên `k3d-shoplake-agent-1`. Image `shoplake-worker:r5-recovery` có ID `sha256:96c8781e1ee56de873259e87a2bbaaa7c5829c78c19e43b1b2933c61b4ade8a2` và chứa bản sửa đọc lại CSV từ SeaweedFS. Job khôi phục run `r5_boot` ở `GOLD_APPLIED` sau khi xác minh Pod cũ đã dừng, kiểm tra Trino rồi giải phóng đúng owner token. Hai snapshot Gold đã chốt trước lỗi vẫn giữ nguyên khi publication W=100 thành công.

| Lượt giao | Runtime | W công bố | Doanh số thuần trong daily và product |
|---|---|---:|---:|
| `S01` | `PUBLISHED` | 100 | 250.000 VND |
| `C102` | `NO_CHANGES` | 100 | 250.000 VND |
| `C101` | `PUBLISHED` | 102 | 150.000 VND |

Reader đọc cùng bản công bố W=102 sau khi replay `r5_boot` và `r5_refund`. Kết quả giữ nguyên manifest, checksum và snapshot IDs. Trino đọc sáu dòng Bronze trong ba snapshot và PostgreSQL còn 0 owner. Các kiểm thử Airflow bao phủ cả bốn DAG, Secret riêng và PVC spool. Luồng publication chạy trong Kubernetes Job của lab.
