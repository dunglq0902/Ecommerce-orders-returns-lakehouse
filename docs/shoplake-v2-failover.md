# ShopLake V2 failover trên Compose

Bài diễn tập chạy Tiny trong một Compose project biệt lập và công bố W=102 trước khi sao lưu. Bản sao chứa dump PostgreSQL của catalog và control plane cùng dữ liệu Raw, metadata Iceberg, tệp Parquet và các báo cáo được công bố trên SeaweedFS.

## Cách chạy

Chạy từ thư mục gốc với Python đã cài dự án, Docker Compose hỗ trợ `!override` và các image được ghim trong `infra/compose.yaml`. Chuẩn bị image worker từ mã hiện tại.

```powershell
docker build -f infra/docker/v2-worker.Dockerfile -t shoplake-v2-worker:failover .
python infra/scripts/v2_failover_drill.py --worker-image shoplake-v2-worker:failover --output data/failover-run
```

Chọn thư mục kết quả mới và riêng tư. Script tạo thông tin kết nối thử nghiệm ở `infra/.runtime` bên trong thư mục kết quả. Lakekeeper sử dụng cùng khóa mã hóa và thông tin truy cập S3 khi phục hồi catalog. Quản lý các thông tin này bên ngoài Git.

Hai project chạy nối tiếp với cổng ngẫu nhiên trên loopback. Project nguồn dừng sau khi ghi và kiểm tra bản sao. Project phục hồi sử dụng network và volume riêng cùng các tên dịch vụ nội bộ để metadata Iceberg đọc được các URI gốc. Script dừng các container của bài diễn tập và giữ volume để kiểm tra lại.

## Điều kiện đạt

- Kiểm tra SHA-256 của dump và object trong bản sao. Sau phục hồi, kiểm tra lại toàn bộ object và danh mục `bucket/key` theo kích thước.
- Mở Lakekeeper và Trino mới từ PostgreSQL và SeaweedFS đã phục hồi. Kiểm tra đúng ID warehouse, đúng sáu event Bronze, đúng ba snapshot Bronze và cả hai snapshot Gold gốc.
- Đọc lại publication qua PostgreSQL cùng manifest và hai CSV. Xác nhận W=102, checksum manifest không đổi và Trino time travel trả cùng doanh thu thuần 150.000 VND từ hai snapshot Gold đã ghim.

Kết quả lưu ở `result.json`. `source_seconds` tính cả khởi động, nạp fixture, đối soát và sao lưu. `restore_seconds` tính từ lúc khởi động project phục hồi đến khi dừng project sau đối soát. Các chỉ số thời gian áp dụng cho bộ Tiny trên Compose.

## Kết quả ngày 04/12/2026

Lượt `shoplake-drill-a7c02fe840` đạt trên PostgreSQL 16.15, Lakekeeper 0.14.1, SeaweedFS 4.48 và Trino 484. Bản sao gồm 152 object và hai dump, tổng cộng 715.917 byte. Project nguồn đã dừng trước khi project phục hồi bắt đầu. Pha nguồn mất 135,890 giây và pha phục hồi mất 48,422 giây.

| Đối soát | Giá trị giữ nguyên sau phục hồi |
|---|---|
| Dataset, run và checkpoint | `shoplake-tiny-v2`, `failover_refund`, W=102 |
| Warehouse ID | `01a240a1-78d8-75a3-8b13-76e3a7849a99` |
| Bronze | 6 event duy nhất, snapshot `4097539053453417146`, `5066990852307857657`, `6238817365290057389` |
| Snapshot Gold daily, product | `2601624789640080635`, `7438583171930624080` |
| SHA-256 của manifest | `ce9df80414517cd0bc8cea28cd166da822561343e00d012eb04f3e4274ec72f4` |
| Doanh thu thuần trên hai snapshot Gold và CSV | 150.000 VND |

Năm kiểm thử sao lưu và phục hồi cục bộ đã qua. Chúng kiểm tra bản sao hỏng, đường dẫn vượt ra ngoài thư mục backup, đích đang có dữ liệu, dữ liệu đọc lại hỏng và bảo toàn đường dẫn cùng metadata object. Bài diễn tập xác nhận khả năng phục hồi bộ Tiny trong lab. Thời gian và dung lượng phục hồi Standard cần phép đo riêng.
