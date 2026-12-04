# Nghiệm thu nguồn ShopLake V2

Kiểm tra ngày 04/12/2026 trên Windows với Eclipse Temurin Java 21.0.12, Python 3.12.10 và mã nguồn Java tại commit `606ec96`. Các bộ dữ liệu tổng hợp dùng seed `42`. Tiny dùng H = 100, Development và Standard dùng H = 0.

## Kiểm tra hồ sơ nguồn

| Profile | Pha | Dòng thực tế | Manifest | Kích thước JSONL (byte) | Khoảng đã kiểm tra |
|---|---|---:|---:|---:|---|
| Tiny | Snapshot | 23 | 4 | 13.870 | Sequence 1–23 |
| Tiny | CDC | 10 | 4 | 6.374 | Vị trí 101–110 |
| Development | Snapshot | 51.100 | 3 | 31.724.001 | Sequence 1–51.100 |
| Development | CDC | 50.000 | 2 | 33.044.176 | Vị trí 1–50.000 |
| Standard | Snapshot | 5.110.000 | 205 | 3.216.372.364 | Sequence 1–5.110.000 |
| Standard | CDC | 5.000.000 | 200 | 3.355.311.933 | Vị trí 1–5.000.000 |

Mỗi lô có số dòng thực tế và SHA-256 khớp manifest. Sequence snapshot và vị trí CDC liên tục trong dữ liệu, kể cả qua ranh giới lô. Standard có 10.110.000 dòng và 6.571.684.297 byte JSONL. Snapshot Standard gồm 100.000 khách hàng, 10.000 sản phẩm, 1.000.000 đơn hàng và 4.000.000 dòng đơn hàng. Tệp lớn nhất có 16.803.970 byte, dưới ngưỡng 32 MiB. Mỗi lô có tối đa 25.000 dòng.

## Thời gian sinh dữ liệu cục bộ

Mỗi profile được chạy lại vào một spool mới với giới hạn Java heap `-Xmx64m`. Thời gian dưới đây gồm khởi động JVM và ghi tệp cục bộ. Đây là một lần đo để kiểm chứng cấu hình heap. Mức RAM của cả tiến trình cần đo riêng.

| Profile | Snapshot (giây) | CDC (giây) | Tổng (giây) |
|---|---:|---:|---:|
| Development | 2,400 | 1,540 | 3,940 |
| Standard | 45,210 | 81,651 | 126,861 |

Lượt sinh lại Standard cho cùng SHA-256 của cả 405 tệp JSONL, cùng byte của 405 manifest và cùng metadata dataset. Hai hash dưới đây tính trên các tệp JSONL Standard nối theo tên tệp trong từng pha. Để tái lập đúng hash, dùng dataset ID `standard-source-check`, seed `42`, H = 0 và 25.000 dòng mỗi lô.

| Pha | SHA-256 |
|---|---|
| Snapshot | `24c3c8246f194f5e58212f6ebd499532de5cef1eda0d035e3cf0e046fac6779d` |
| CDC | `2701c655103c967b113bffcb2d39f1eec3a54f0e8baabebc87fc7b3864356a0a` |

## Kiểm tra tương thích và giao lại Tiny

Ba unit test Java của module nguồn đều đạt. Java `validate-v2` đọc đủ 33 event từ tám manifest. SHA-256 của từng payload chuẩn hóa khớp kết quả tính độc lập trong Python. Lượt kiểm tra SeaweedFS trước đó giao một lô, tiếp tục giao bảy lô rồi báo 0 lô mới khi chạy lại. Một cursor mới xác minh lại cả tám lô đã có trên landing.

Kết quả đối chiếu Trino với oracle SQLite đã lưu cho hai checkpoint của `tiny-source-check`. Lượt chạy lại oracle trên spool cho cùng các tổng dưới đây.

| W | Dòng Gold ngày | Dòng Gold sản phẩm | Doanh số gộp (VND) | Tiền hoàn (VND) | Doanh số thuần (VND) |
|---:|---:|---:|---:|---:|---:|
| 100 | 3 | 5 | 972.000 | 0 | 972.000 |
| 110 | 4 | 7 | 1.134.000 | 72.000 | 1.062.000 |

## Lệnh tái lập

Chạy từ thư mục gốc repo. Chọn đường dẫn spool mới để đo thời gian sinh dữ liệu. Nếu tạo lại đúng bộ nguồn, có thể giữ dataset ID để so sánh hash theo từng tệp.

```powershell
.\java\mvnw.cmd -f java/shoplake-source/pom.xml --batch-mode package
$sourceJar = 'java/shoplake-source/target/shoplake-source-0.1.0-SNAPSHOT.jar'
$standard = @('--profile', 'standard', '--dataset', 'standard-source-check',
  '--seed', '42', '--high-watermark', '0', '--batch-rows', '25000',
  '--spool', 'data/standard-source-check')
Measure-Command { java -Xmx64m -jar $sourceJar generate snapshot @standard | Write-Host }
Measure-Command { java -Xmx64m -jar $sourceJar generate history @standard | Write-Host }
```

Dùng Python sau để đối chiếu số dòng, khoảng vị trí và SHA-256 của Standard với manifest.

```python
import hashlib
import json
from pathlib import Path
import re

spool = Path("data/standard-source-check")
for prefix, field, end in (
    ("S", "snapshot_sequence", 5_110_000),
    ("C", "source_position", 5_000_000),
):
    positions = re.compile(rb'"' + field.encode() + rb'"\s*:\s*(\d+)')
    next_position = 1
    combined = hashlib.sha256()
    for path in sorted(spool.glob(f"{prefix}*.manifest.json")):
        manifest = json.loads(path.read_bytes())
        data = (spool / manifest["file_name"]).read_bytes()
        assert len(data) <= 32 * 1024 * 1024 and data.endswith(b"\n")
        assert data.count(b"\n") == manifest["row_count"] <= 25_000
        assert hashlib.sha256(data).hexdigest() == manifest["checksum"]
        assert next_position == manifest[f"first_{field}"]
        start = next_position
        for position in positions.finditer(data):
            assert int(position.group(1)) == next_position
            next_position += 1
        assert next_position - start == manifest["row_count"]
        assert next_position - 1 == manifest[f"last_{field}"]
        combined.update(data)
    assert next_position == end + 1
    print(prefix, end, combined.hexdigest())
```

Để tái lập Tiny, dùng `--dataset tiny-source-check --profile tiny --high-watermark 100 --spool data/tiny-source-check` cho cả hai pha. Chọn `--batch-rows 7` cho snapshot và `--batch-rows 3` cho CDC. Sau đó chạy Java `validate-v2` với tám cờ `--manifest` tương ứng. Dùng `python oracle/v2.py --source data/tiny-source-check --checkpoint 100` và lặp lại với `--checkpoint 110` để kiểm tra tổng tiền. Quy trình giao lại dùng `produce --max-batches 1` lần đầu và `produce` với cùng spool và landing URI cho hai lần tiếp theo. Xem các tùy chọn S3 trong [tài liệu CLI](../java/shoplake-source/README.md).

Kiểm tra Standard ở đây xác minh generator, cấu trúc vị trí và byte của bộ nguồn. Nghiệm thu tải Standard qua k3d, publication lag và diễn tập cutover thuộc bộ kiểm tra R7.
