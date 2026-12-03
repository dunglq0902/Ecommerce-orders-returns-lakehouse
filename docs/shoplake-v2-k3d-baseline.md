# ShopLake v2 — Kiểm chứng R0 và R1 trên k3d

## R0 — Baseline v1

Chạy từ gốc checkout bằng Python và `kubectl`. Cần cụm k3d `shoplake` có PostgreSQL, SeaweedFS, Lakekeeper và Trino đang chạy, cùng cấu hình `shoplake-config`, secret `shoplake-secrets` và image worker v1. Script dùng tài nguyên của lab hiện có.

```powershell
k3d cluster start shoplake
python infra/scripts/v2_v1_baseline.py --node k3d-shoplake-agent-1
```

Job chạy ba lần nối tiếp. Mỗi lần nạp B01, B02 và B03, chạy đủ sáu bước dbt của v1 rồi công bố hai báo cáo CSV. Mỗi lần dùng schema, đường dẫn Raw và con trỏ báo cáo riêng bắt đầu bằng `r0_tiny_`. Job dùng cơ chế khóa chung của v1. Chạy khi kho không có writer khác.

Bộ Tiny gồm ba đơn và mười bản ghi giao nhận. Fixture cố định nên không cần seed. Script ghi SHA-256 của sáu tệp nguồn và đối chiếu Gold theo đáp án tính tay trong `fixtures/expected.json`. Run phải có mười dòng Bronze và doanh thu thuần 150.000 VND. Thời gian tổng gồm khởi tạo và claim run, ingest, sáu bước dbt, và công bố. Truy vấn xác minh sau khi công bố nằm ngoài thời gian tổng.

### Cấu hình đã đo

| Hạng mục | Giá trị |
|---|---|
| Mã nguồn v1 | `9a5038004f1e` |
| Cụm | `k3d-shoplake`, K3s 1.35.8, một server và hai agent |
| Nút chạy Job | `k3d-shoplake-agent-1` |
| Docker VM | 12 CPU, 7,61 GiB RAM |
| Giới hạn Job | 1 CPU, 768 MiB RAM |
| Giới hạn Trino | 2 CPU, 2.304 MiB RAM |
| Giới hạn SeaweedFS | 2 CPU, 768 MiB RAM |
| Giới hạn PostgreSQL / Lakekeeper | 1 CPU mỗi dịch vụ, 512 / 384 MiB RAM |
| Image Job | `shoplake-dbt:0.2.0`, image ID trên k3d `sha256:91db66c27ed92a77b80be91bbe993caa1b9fa5611f1d9a4225245065d6532353` |
| Runtime | Python 3.12.15, PyIceberg 0.12.0, Trino 484, dbt-core 1.11.16, dbt-trino 1.10.6 |
| dbt | Target `dev`, một thread, staging view |

Đối chiếu SHA-256 khớp với checkout cho 63 tệp mã nguồn Python/dbt, sáu tệp Tiny và tệp đáp án. Ba lần dùng cùng Pod và dịch vụ. Lần đầu có full parse dbt sau khi Job khởi động. Các lần tiếp theo có thể dùng cache. Build và nạp image cho R1 diễn ra trong lúc chạy lần thứ hai và thứ ba. Khi đo so sánh R7, dùng chung dữ liệu, phiên bản và giới hạn tài nguyên, đồng thời ghi điều kiện cache của từng lần.

### Kết quả ngày 04/12/2026

Cả ba lần đạt đủ cổng dbt, snapshot, Bronze, doanh thu, tỷ lệ và báo cáo sản phẩm.

| Lần | Ingest (s) | dbt (s) | Công bố (s) | Tổng (s) | Bronze | Thuần (VND) |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 26,754 | 129,546 | 0,488 | 156,943 | 10 | 150.000 |
| 2 | 23,989 | 105,717 | 0,587 | 130,344 | 10 | 150.000 |
| 3 | 27,761 | 126,504 | 0,382 | 154,700 | 10 | 150.000 |

```powershell
kubectl --context k3d-shoplake -n shoplake logs job/r0-tiny-6c2b5947e5
```

Nếu Job thất bại, log có run ID và schema đã dùng. Kiểm tra PostgreSQL và tiến trình ghi trước khi xử lý một run còn `RUNNING`.

## R1 — Java → Iceberg → Trino

Build CLI trong thư mục `java` theo hướng dẫn của module Java. Trong PowerShell, đặt `$cliTarget` thành đường dẫn thư mục `java/shoplake-cli/target` chứa `shoplake-cli-0.1.0-SNAPSHOT.jar`. Giữ cùng fixture và cấu hình lab.

```powershell
$jar = Join-Path $cliTarget "shoplake-cli-0.1.0-SNAPSHOT.jar"
$jarHash = (Get-FileHash -LiteralPath $jar -Algorithm SHA256).Hash.ToLowerInvariant()
$smokeTag = "shoplake-java-smoke:" + $jarHash.Substring(0, 12)
docker build --build-context "java_artifact=$cliTarget" -f infra/scripts/v2_java_smoke.Dockerfile -t $smokeTag .
k3d image import -c shoplake $smokeTag
python infra/scripts/v2_java_smoke.py --image $smokeTag --node k3d-shoplake-agent-1
```

Java ghi Tiny vào bảng Iceberg riêng `r1_java_*_bronze.events`. Trino đọc lại mã định danh, thứ tự, nội dung chuẩn hoá, hash và checksum, đối chiếu với Python validator v1. Lần ghi đầu tạo ba snapshot. Lần replay phải giữ nguyên mười dòng và ba snapshot. Log Job lưu SHA-256 của JAR đã chạy.

Job `r1-java-2439a83363` hoàn tất ngày 04/12/2026 với JAR SHA-256
`29160eceee44412da51da2e6c882994ce25181f11b7764fe88626647dff60646`
và Temurin 21.0.13.1. Trino đọc đúng mười dòng. Lần ghi mất 10,585 giây, lần replay mất 11,869 giây. Ba ID snapshot giống nhau sau replay.

```powershell
kubectl --context k3d-shoplake -n shoplake logs job/r1-java-2439a83363
```
