# ShopLake vận hành và nghiệm thu

## Khởi chạy an toàn

- Gán một `SCHEMA_PREFIX` riêng, ví dụ `tiny`. Dùng tối đa 40 ký tự, bắt đầu bằng chữ cái thường và chỉ gồm chữ cái thường, chữ số hoặc dấu gạch dưới. Giữ giá trị `--dataset`, prefix landing và đường dẫn báo cáo cố định cho dataset đó.
- Build cả hai JAR Java bằng `java/mvnw.cmd -f java/pom.xml verify`. Dùng [CLI nguồn Java](../java/shoplake-source/README.md) từ máy phát dữ liệu hoặc `infra/scripts/render_source.py` để render Job snapshot, Job history và Deployment producer hoặc continuous trong k3d. Tạo PVC nguồn và dùng chung đường dẫn ACK theo dataset nếu bật backpressure.
- Chạy `python -m shoplake --env-file .env migrate` trước khi nạp nguồn. Lệnh này tạo schema PostgreSQL `shoplake` trên database mới. Với hệ thống cũ, thực hiện quy trình nâng cấp bên dưới. Đăng ký tổng số dòng snapshot, ID snapshot và watermark H bằng `init-dataset`. Chọn H theo manifest nguồn.
- Chạy `cycle` với Java CLI đã build, prefix landing S3 và run key ổn định cho mỗi lượt. Công bố snapshot trước, rồi xử lý CDC từ W đã áp dụng. `AWAITING_SNAPSHOT` và `NO_CHANGES` là trạng thái bình thường khi chưa đủ đầu vào.
- Mỗi publication chứa snapshot ID của hai bảng Gold, checkpoint nguồn và checksum của CSV. PostgreSQL lưu con trỏ. Xem [cấu hình Streamlit](../dashboard/README.md) để cấp quyền đọc.

## Nâng cấp từ shoplake_v2

1. Dừng lịch Airflow, producer và writer cũ. Sao lưu PostgreSQL cùng các object liên quan, ghi lại checkpoint và checksum publication gần nhất. Giữ nguyên dataset, warehouse và schema prefix. Prefix cũ gồm `v2_` và tối đa 40 ký tự theo sau vẫn hợp lệ.
2. Dùng tài khoản sở hữu schema và có quyền tạo schema trên database. Chạy `python -m shoplake --env-file .env migrate`. Với lịch sử V001–V003 đã biết, lệnh đổi tên schema và bảng lịch sử tại chỗ, cập nhật hàm và ràng buộc trong một giao dịch. Khi gặp lỗi, PostgreSQL hoàn tác giao dịch. Nếu có cả hai schema, thiếu lịch sử hoặc sai checksum, dừng để đối soát từ bản sao lưu. Không xóa schema để chạy tiếp.
3. Chạy lại `migrate`, đối chiếu dataset, checkpoint và publication trước khi mở lại writer mới. Không dùng lại binary cũ trên database đã nâng cấp. Khi cần quay lui sau commit, khôi phục bản sao đã kiểm chứng vào môi trường tách biệt trước khi chuyển dịch vụ.
4. Replay đọc đúng URI đã đăng ký dưới `v2/dataset_id=…` hoặc `dataset_id=…`. Batch mới dùng `dataset_id=…`. Giữ nguyên vị trí Raw và dùng prefix landing riêng khi phục hồi.

## Cấu hình tương thích

Các tên `SHOPLAKE_V2_*` tương ứng với `SHOPLAKE_*` vẫn được nhận cho dashboard (`DATASET_ID`, `READ_DSN`), worker (`ACK_DIR`), Airflow (`WORKER_IMAGE`, `DATASET`, `SCHEMA_PREFIX`, `LANDING_PREFIX`, `OPS_SECRET`, `SPOOL_PVC`) và Java (`TEST_FAILURE`, chỉ dùng trong môi trường thử lỗi). Hai tên cùng nguồn có giá trị khác nhau và đều khác rỗng sẽ báo lỗi. Với Python, biến tiến trình ghi đè tệp cấu hình, kể cả khi đặt rỗng. Tham số `--ack-dir` ưu tiên cao nhất. Khi triển khai dashboard Kubernetes, ánh xạ khóa Secret cũ sang biến `SHOPLAKE_READ_DSN` nếu chưa đổi tên khóa.

Deployment producer và continuous do `render_source.py` tạo mặc định chờ sau 8 batch chưa có ACK. Gắn cùng PVC với worker qua `SHOPLAKE_SPOOL_PVC` hoặc `--spool-pvc`. Chỉ tạo `/spool/<dataset>/acks/<batch_id>.ack` sau khi Bronze đã xác nhận. Kiểm tra log chờ ACK nếu nguồn ngừng phát.

## Recovery và bảo trì

Khi mất kết nối giữa lúc append Iceberg, giữ nguyên batch, commit group và owner token. Đối soát snapshot theo giao thức trong tài liệu Java trước khi retry. Nếu PostgreSQL còn writer, xác minh pod hoặc tiến trình cũ đã dừng, truy vấn Trino đã kết thúc và commit Iceberg đã được đối soát. `clear-stopped-writer --owner-token <uuid>` chỉ giải phóng ownership của đúng lần ghi đó. Resume bằng run key cũ để giữ cửa sổ Bronze và các nhóm Gold đã lưu.

Để dựng lại từ Raw, chạy `python -m shoplake.runtime restore-landing --dataset <id> --destination s3://<bucket>/<replay-prefix>/` với cấu hình của nguồn. Lệnh kiểm tra checksum theo registry và phục hồi tên tệp mà manifest tham chiếu. Sau khi phục hồi đủ lô, bootstrap với cùng metadata snapshot trong một PostgreSQL control database và schema Iceberg riêng. Đối soát tại checkpoint cần phục hồi trước khi định tuyến báo cáo.

Lệnh `maintenance --dataset <id> --metrics` xuất tiến độ nguồn, checkpoint và tuổi bản công bố để thu thập bằng Prometheus. `--compact` tối ưu tệp Bronze và Gold dưới khóa writer. `--expire-after-days DAYS` áp dụng cho Gold với ngưỡng tối thiểu 14 ngày và bỏ qua bảng khi snapshot của publication đang phục vụ gần ngưỡng xóa. Giữ snapshot Bronze phục vụ đối soát commit. Bật expiration sau khi kiểm chứng bản sao lưu và quy trình khôi phục.

Dừng producer ngoài hệ thống và xác nhận cấu hình host kết nối đúng cụm k3d. Chạy `python infra/scripts/backup_lab.py create --output <thư-mục-mới> --env-file <cấu-hình-host>`. Backup giữ khóa writer, lưu dump PostgreSQL cùng ba bucket ứng dụng, rồi xác minh checksum. Chạy `python infra/scripts/backup_lab.py restore-drill --output <thư-mục-backup>` để phục hồi hai database mới và đối soát checkpoint, hash publication và checksum object. Bước này giữ nguyên các bucket và dịch vụ đang chạy.

## Nghiệm thu R7

1. Đo các cấu hình ứng viên với cùng bộ dữ liệu, seed, cấu hình cluster và giới hạn tài nguyên. Ghi rõ trạng thái cache. Chạy riêng từng phép đo generator, ingestion, Silver và Gold với ít nhất ba lượt.
2. Chạy Tiny, Pilot và [Standard](shoplake-scale-acceptance.md). Đối chiếu từng dòng của hai CSV tại cùng checkpoint bằng `python oracle/reports.py --source <spool> --checkpoint <W> --daily-csv <daily.csv> --product-csv <product.csv>`.
3. Đo [tải normal và peak](shoplake-load-validation.md). Ghi thời gian, bytes đọc, số file/snapshot, RSS, lỗi và checkpoint. Chốt cửa sổ xả backlog trước khi chạy stress.
4. Chuyển dashboard sau khi báo cáo đối chiếu khớp tại cùng W và [diễn tập khôi phục](shoplake-failover.md) thành công. Khi cần rollback, phục hồi cấu hình và publication đã được xác minh trong diễn tập.
