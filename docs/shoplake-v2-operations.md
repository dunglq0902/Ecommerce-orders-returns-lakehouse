# ShopLake V2 vận hành và nghiệm thu

## Khởi chạy an toàn

- Gán một `SCHEMA_PREFIX` riêng theo mẫu `v2_<scope>`. Giữ `DATASET_ID`, prefix landing và đường dẫn báo cáo cố định cho dataset đó. V1 tiếp tục đọc manifest V1.
- Build cả hai JAR Java bằng `java/mvnw.cmd -f java/pom.xml verify`. Dùng [CLI nguồn Java](../java/shoplake-source/README.md) từ máy phát dữ liệu hoặc `infra/scripts/render_v2_source.py` để render Job snapshot, Job history và Deployment producer trong k3d. Tạo PVC nguồn và dùng chung đường dẫn ACK theo dataset nếu bật backpressure.
- Chạy `python -m shoplake.v2_runtime migrate` trước khi nạp nguồn. Đăng ký tổng số dòng snapshot, ID snapshot và watermark H bằng `init-dataset`. Chọn H theo manifest nguồn.
- Chạy `cycle` với Java CLI đã build, prefix landing S3 và run key ổn định cho mỗi lượt. Công bố snapshot trước, rồi xử lý CDC từ W đã áp dụng. `AWAITING_SNAPSHOT` và `NO_CHANGES` là trạng thái bình thường khi chưa đủ đầu vào.
- Mỗi publication chứa snapshot ID của hai bảng Gold, checkpoint nguồn và checksum của CSV. PostgreSQL lưu con trỏ V2. Cấu hình Streamlit qua `SHOPLAKE_V2_DATASET_ID` và `SHOPLAKE_V2_READ_DSN`, dùng vai trò chỉ đọc view `shoplake_v2.latest_publications`.

## Recovery và bảo trì

Khi mất kết nối giữa lúc append Iceberg, giữ nguyên batch, commit group và owner token. Đối soát snapshot theo giao thức trong tài liệu Java trước khi retry. Nếu PostgreSQL còn writer V2, xác minh pod hoặc tiến trình cũ đã dừng, truy vấn Trino đã kết thúc và commit Iceberg đã được đối soát. `clear-stopped-writer --owner-token <uuid>` chỉ giải phóng ownership của đúng lần ghi đó. Resume bằng run key cũ để giữ cửa sổ Bronze và các nhóm Gold đã lưu.

Để dựng lại từ Raw, chạy `python -m shoplake.v2_runtime restore-landing --dataset <id> --destination s3://<bucket>/<replay-prefix>/` với cấu hình của nguồn. Lệnh kiểm tra checksum theo registry và phục hồi tên tệp mà manifest tham chiếu. Sau khi phục hồi đủ lô, bootstrap với cùng metadata snapshot trong một PostgreSQL control database và schema Iceberg riêng. Đối soát tại checkpoint cần phục hồi trước khi định tuyến báo cáo.

Lệnh `maintenance --dataset <id> --metrics` xuất tiến độ nguồn, checkpoint và tuổi bản công bố để thu thập bằng Prometheus. `--compact` tối ưu tệp Bronze và Gold dưới khóa writer. `--expire-after-days DAYS` áp dụng cho Gold với ngưỡng tối thiểu 14 ngày và bỏ qua bảng khi snapshot của publication đang phục vụ gần ngưỡng xóa. Giữ snapshot Bronze phục vụ đối soát commit. Bật expiration sau khi kiểm chứng bản sao lưu và quy trình khôi phục.

Tạo backup k3d bằng `infra/scripts/backup_lab.py create --include-v2`. Backup giữ cả khóa V1 và V2, lưu dump PostgreSQL cùng ba bucket ứng dụng, rồi xác minh checksum. `restore-drill` xuất bản kiểm tra trên hai database mới và đối soát checkpoint và hash publication. Diễn tập failover đầu cuối cần khôi phục các object vào kho cô lập và đọc lại báo cáo đã công bố từ bản khôi phục.

## Nghiệm thu R7

1. Đo baseline và candidate với cùng bộ dữ liệu, seed, cấu hình cluster và giới hạn tài nguyên. Ghi rõ trạng thái cache. Chạy riêng từng phép đo generator, ingestion, Silver và Gold với ít nhất ba lượt.
2. Chạy Tiny trước, rồi Pilot và Standard. Standard gồm 1 triệu đơn, 5,11 triệu snapshot record và 5 triệu CDC event. Chạy SQLite oracle với cùng W và đối chiếu CSV đã công bố bằng `python oracle/v2.py --source <spool> --checkpoint <W> --daily-csv <daily.csv> --product-csv <product.csv>`.
3. Đo tải normal ở 50 EPS trong 60 phút và publication lag p95 dưới 10 phút. Đo peak ở 200 EPS trong 30 phút và backlog về 0 trong 30 phút sau cửa sổ tải. Ghi thời gian, bytes đọc, số file/snapshot, RSS, lỗi và checkpoint. Chốt cửa sổ xả backlog trước khi chạy stress.
4. Thực hiện cutover dashboard sau khi báo cáo đối chiếu khớp tại cùng W và diễn tập khôi phục thành công. Khi rollback, chuyển cấu hình dashboard về publication V1 đã xác minh. Quá trình đưa event mới về nguồn V1 cần một kế hoạch tương thích riêng.

`benchmarks/v2_publication_lag.py` đo từ lúc manifest xuất hiện trên S3 đến publication đầu tiên có W bao phủ lô. Chỉ định khoảng vị trí nguồn phủ hết các lô của lần đo. Dùng `--gate normal` hoặc `--gate peak` sau khi chạy producer với tốc độ và thời lượng nêu trên. Lưu kèm số đo thời gian ở producer để theo dõi thời gian chờ đóng lô.
