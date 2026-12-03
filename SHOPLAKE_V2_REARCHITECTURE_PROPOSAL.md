# 3. Kiến trúc ShopLake v2 tôi đề xuất

Tên dự án có thể đổi thành:

**ShopLake — Incremental Ecommerce Lakehouse with Java, Apache Iceberg, Trino, dbt and Kubernetes**

Thay vì xây dựng một pipeline batch đơn thuần, ShopLake sẽ trở thành một **Incremental ELT Lakehouse**, có nguồn liên tục, quản lý checkpoint, xử lý dữ liệu đến muộn và phục hồi sau sự cố.

### SHOPLAKE V2 — TARGET ARCHITECTURE

```mermaid
flowchart TD
    subgraph S[01 — SOURCE LAYER]
        G[Java Data Generator / Producer]
        G --- H[Snapshot · Historical CDC · Continuous feed]
    end
    subgraph L[02 — LANDING & INGESTION]
        I[Java ingestion] -.-> Q[Quarantine / DLQ]
    end
    subgraph D[03 — LAKEHOUSE / SEAWEEDFS]
        R[Raw Zone: Immutable JSONL + manifest]
        B[Bronze Zone — Iceberg: Events + source positions + lineage]
        V[Silver Zone — Iceberg: Validated current entities + facts]
        M[Gold Zone — Iceberg: Incremental data marts + KPI]
        R --> B --> V --> M
    end
    subgraph U[04 — SERVING LAYER]
        P[Published reports / Streamlit]
        P --- T[Manifest · Snapshot IDs · Checkpoint]
    end
    subgraph C[COMPUTE, CONTROL & ORCHESTRATION]
        DB[dbt + Trino]
        LK[Lakekeeper]
        PG[PostgreSQL Ops]
        AF[Airflow]
        K8[Kubernetes]
        O[Observability]
    end
    H --> I --> R
    M --> P
```

dbt điều khiển SQL; Trino thực thi biến đổi; Lakekeeper quản lý catalog; SeaweedFS lưu object; Airflow điều phối workload trên Kubernetes.

## 3.1. Tech Stack chính thức đề xuất

| Layer | Công nghệ | Ngôn ngữ |
|---|---|---|
| Data Generator | Java + Datafaker | Java |
| Data Producer | Java + AWS SDK | Java |
| Data Contracts | Java Record + JSON Schema + Jackson | Java/JSON |
| Ingestion | Java + Iceberg API | Java |
| Storage | SeaweedFS | — |
| File Format | Apache Parquet | — |
| Table Format | Apache Iceberg v2 | — |
| Catalog | Lakekeeper | — |
| Query Engine | Trino | SQL |
| Transformation | dbt Core + dbt-trino | SQL/Jinja/YAML |
| Control Database | PostgreSQL | SQL |
| Orchestration | Apache Airflow | Python |
| Infrastructure | Kubernetes, Helm, k3d | YAML |
| Dashboard | Streamlit | Python |
| Data Oracle | Python | Python |
| Monitoring | Prometheus-compatible metrics, Grafana khi cần | YAML/PromQL |
| CI/CD | GitHub Actions hoặc CI tương đương | YAML |

Tôi không đề xuất chuyển toàn bộ project sang Java. Nên sử dụng ngôn ngữ theo đúng trách nhiệm của từng thành phần.

Java là ngôn ngữ chính cho application xử lý nguồn; SQL là ngôn ngữ chính cho transformation; Python phục vụ orchestration, kiểm thử độc lập và giao diện.

Lakekeeper có tài liệu hỗ trợ S3-compatible storage, bao gồm SeaweedFS. Vì vậy, không có lý do kiến trúc bắt buộc phải thay SeaweedFS bằng MinIO. Vẫn cần kiểm chứng tổ hợp phiên bản và cơ chế credential thực tế. ([Lakekeeper Iceberg Catalog](https://docs.lakekeeper.io/))

# 4. Rearchitect Data Source

Đây là phần tôi đồng ý nên xây lại gần như hoàn toàn.

## 4.1. Giữ quy mô nguồn v2

Quy mô được đề xuất trong Technical Specification khá hợp lý cho một dự án portfolio lớn.

| Thực thể | V1 | V2 tại H |
|---|---:|---:|
| Customer | Chưa có | 100.000 |
| Product | 500 | 10.000 |
| Order | 1.000.000 | 1.000.000 |
| Order Item | 1.999.875 | 4.000.000 |
| Return | Phát sinh trong lịch sử | 0 theo giả định snapshot |
| Snapshot records | — | **5.110.000** |
| CDC sau snapshot | — | **5.000.000** |
| Tổng envelope hợp lệ v2 | — | **10.110.000** |

Đây là mục tiêu thiết kế, chưa phải khối lượng đã xử lý thành công của v2. ([REARCHITECTURE_PLAN.md](REARCHITECTURE_PLAN.md))

### Phân bổ 100.000 khách hàng

| Nhóm | Số lượng |
|---|---:|
| Chưa mua | 20.000 |
| Thông thường | 50.000 |
| Thường xuyên | 25.000 |
| VIP | 5.000 |

### Đóng góp vào 1 triệu đơn tại snapshot

| Nhóm | Số đơn |
|---|---:|
| Thông thường | 150.000 |
| Thường xuyên | 500.000 |
| VIP | 350.000 |

Tôi giữ nguyên phân bố khách hàng trong spec. Cách phân bố này tốt hơn việc sử dụng random uniform, vì nó cho phép mô phỏng độ lệch dữ liệu, khách hàng hoạt động mạnh và các SKU phổ biến.

## 4.2. Thiết kế lại Data Generator thành ba chế độ

| Chế độ | Nhiệm vụ | Cách chạy |
|---|---|---|
| Snapshot | Sinh trạng thái ban đầu tại H | Kubernetes Job |
| Historical CDC | Sinh 5 triệu thay đổi sau H | Kubernetes Job |
| Continuous Feed | Phát sự kiện liên tục theo tốc độ đặt trước | Kubernetes Deployment |

Ví dụ CLI mục tiêu:

```bash
shoplake generate snapshot \
  --profile standard \
  --seed 42

shoplake generate history \
  --events 5000000

shoplake produce \
  --rate 200 \
  --resume
```

Không nên sử dụng một chương trình Java giữ toàn bộ 1 triệu Order, 4 triệu OrderItem và 5 triệu CDC event trong RAM.

Generator cần sinh theo luồng, sử dụng bounded buffer và một state store bền vững hoặc thuật toán sinh tái lập. Có thể sử dụng SQLite/embedded KV cho state cục bộ nếu thật sự cần, sau khi đo dung lượng và tốc độ truy cập.

## 4.3. Tách Generator khỏi Producer

Đây là hai trách nhiệm khác nhau.

```mermaid
flowchart LR
    G[Generator: Sinh dữ liệu hợp lệ] --> S[Spool: Lưu sự kiện chờ gửi] --> P[Producer: Phát sự kiện]
```

Generator chịu trách nhiệm về logic nghiệp vụ: khách nào mua hàng, mua sản phẩm gì, bao giờ thanh toán, hoàn trả.

Producer chịu trách nhiệm về tốc độ phát, retry, duplicate delivery, out-of-order delivery, cursor và backpressure.

Việc tách hai phần này giúp thử tải pipeline mà không bị lẫn hiệu năng sinh dữ liệu với hiệu năng vận chuyển dữ liệu.

## 4.4. Mô hình dữ liệu nguồn

```mermaid
erDiagram
    Customer ||--o{ Order : "1 : N"
    Product ||--o{ OrderItem : "1 : N"
    Order ||--o{ OrderItem : "1 : N"
    OrderItem ||--o{ Return : "1 : N"
    Order ||--o{ Return : "1 : N"
    Customer {
        string customer_id PK
        string name
        string segment
        string email
        string phone
        string address
    }
    Product {
        string product_id PK
        string name
        string category
        bigint list_price_vnd
    }
    Order {
        string order_id PK
        string customer_id FK
        string status
        timestamp created_at
        timestamp completed_at
    }
    OrderItem {
        string order_item_id PK
        string order_id FK
        string product_id FK
        int quantity
        bigint unit_price
    }
    Return {
        string return_id PK
        string order_id FK
        string item_id FK
        string status
        bigint refund_amount
    }
```

Năm thực thể cốt lõi của nguồn v2. Giữ quan hệ FK và grain rõ ràng.

Sau khi năm thực thể này chạy ổn định, mới mở rộng thêm:

| Entity bổ sung | Ý nghĩa |
|---|---|
| Payment | Phương thức, trạng thái thanh toán |
| Shipment | Vận chuyển và giao hàng |
| Seller | Nhà bán hàng |
| Promotion | Giảm giá và chiến dịch |
| Inventory | Tồn kho |
| Customer Address | Lịch sử địa chỉ giao hàng |

Không nên bổ sung tất cả ngay, vì khi thêm Payment hoặc Promotion, các công thức gross, refund và net sales hiện tại cũng phải được định nghĩa lại.

## 4.5. Sửa Data Contract

Envelope v2 hiện tại vẫn thiếu một số trường quan trọng. Đặc biệt, `source_position` đang được lưu thông qua chỉ mục giao nhận bên ngoài thay vì có mặt trực tiếp trong event. ([TECHNICAL_SPECIFICATION.md](TECHNICAL_SPECIFICATION.md))

Tôi đề xuất đưa trực tiếp các trường định danh và truy vết vào envelope.

Ví dụ event hoàn tiền:

```json
{
  "event_id": "evt-000005100101",
  "dataset_id": "shoplake-standard-v2",
  "source_system": "synthetic_shop",
  "schema_version": 2,
  "entity_type": "return",
  "entity_id": "RET00001001",
  "source_version": 2,
  "source_position": 5100101,
  "transaction_id": "txn-00001001",
  "transaction_sequence": 1,
  "transaction_event_count": 1,
  "operation": "UPDATE",
  "record_type": "CDC",
  "occurred_at": "2026-12-03T08:00:00Z",
  "payload": {
    "return_id": "RET00001001",
    "order_id": "ORD00010001",
    "order_item_id": "ITEM00040001",
    "status": "refunded",
    "return_quantity": 1,
    "refund_amount_vnd": 250000,
    "returned_at": "2026-12-03T08:00:00Z",
    "source_system": "synthetic_shop",
    "created_at": "2026-12-03T07:30:00Z",
    "updated_at": "2026-12-03T08:00:00Z",
    "deleted_at": null
  }
}
```

| Trường | Vai trò |
|---|---|
| `dataset_id` | Phân biệt các bộ nguồn |
| `event_id` | Nhận diện sự kiện để dedup |
| `source_position` | Vị trí trong lịch sử CDC |
| `source_version` | Phiên bản của một entity |
| `transaction_id` | Nhóm thay đổi thuộc cùng transaction |
| `transaction_sequence` | Thứ tự event trong transaction |
| `transaction_event_count` | Kiểm tra transaction đã đủ event |
| `operation` | SNAPSHOT/INSERT/UPDATE/DELETE |
| `record_type` | Snapshot hay CDC |
| `occurred_at` | Thời điểm nghiệp vụ |

Snapshot record có thể để `source_position` null và sử dụng `snapshot_id`, `snapshot_sequence` cùng H trong manifest, thay vì giả định snapshot có các vị trí CDC riêng.

Ngoài ra cần định nghĩa canonical serialization độc lập với Java/Python: encoding UTF-8, thứ tự key, timestamp precision, null, escaping, kiểu số và cách xử lý field không được nhận diện. Không sử dụng mặc định của Jackson và Pydantic rồi kỳ vọng hai runtime luôn tạo cùng checksum.

# 5. Sửa cơ chế Checkpoint — vấn đề nghiêm trọng nhất của v2

Kế hoạch hiện tại đưa ra quy tắc W: chỉ công bố đến vị trí nguồn liên tục cao nhất đã nhận đủ. Đây là một cơ chế đúng về tính nhất quán theo prefix nguồn.

Tuy nhiên, nó có một vấn đề rất lớn khi kết hợp với dữ liệu đến muộn 24 giờ.

### Mô phỏng khoảng trống trong source positions

| 101 | 102 | 103 | 104 | 105 |
|---|---|---|---|---|
| Đã nhận | Thiếu | Đã nhận | Đã nhận | Đã nhận |

- Vị trí đã nhận cao nhất: **105**
- W được phép công bố: **101**

Dù 103–105 đã ở Bronze, checkpoint vẫn không thể vượt qua 101.

**Cho event 102 đến hệ thống:** Khoảng trống đã được lấp. Hệ thống có thể tiến tới 105 nếu các transaction và kiểm tra chất lượng đều hoàn tất.

Với tốc độ 50 events/giây, chỉ một source position bị giữ lại trong 24 giờ có thể khiến tối đa khoảng 4,32 triệu sự kiện tiếp theo phải chờ để được công bố theo prefix.

Do đó, cần phân biệt rõ:

| Loại tiến độ | Ý nghĩa |
|---|---|
| `producer_cursor` | Producer đã bàn giao đến đâu |
| `max_received_position` | Vị trí cao nhất từng nhận |
| `contiguous_position` | Vị trí liên tục không có khoảng trống |
| `applied_checkpoint` | Silver/Gold đã xử lý đến đâu |
| `published_checkpoint` | Báo cáo đã công bố đến đâu |

Tôi đề xuất hai chế độ xử lý:

**Strict consistency:** giữ W như thiết kế hiện tại. Phù hợp khi cần chứng minh kết quả chính xác theo trạng thái nguồn tại một vị trí xác định.

**Eventual consistency:** cho phép xử lý sự kiện nhận được, kể cả khi có gap; kiểm tra quan hệ, version và sửa báo cáo khi dữ liệu còn thiếu đến. Báo cáo phải ghi rõ completeness và không được tuyên bố đã xử lý đầy đủ đến vị trí cao nhất.

Trong v2.0 nên triển khai strict consistency trước. Tách riêng business event đến muộn khỏi transport gap: một khoản hoàn xảy ra sau ngày tạo đơn 24 giờ vẫn có thể được truyền đúng thứ tự CDC và không làm chặn W. Kịch bản mất hoặc giao đảo thứ tự source position nên là bài kiểm thử riêng.

Đây là hai loại lateness khác nhau mà Technical Specification cần định nghĩa lại.

# 6. Rearchitect Ingestion: Python sang Java

## 6.1. Bộ thư viện Java

| Hiện tại | Đề xuất |
|---|---|
| Python 3.12 | Java 21 LTS làm baseline ứng viên |
| argparse | Picocli |
| Pydantic | Java Record + Jakarta Validation |
| json/orjson | Jackson |
| Faker | Datafaker |
| boto3 | AWS SDK for Java v2 |
| PyArrow/PyIceberg | Apache Iceberg Java API + Parquet |
| psycopg | PostgreSQL JDBC |
| trino Python client | Trino JDBC |
| SQL migrations | Flyway |
| pytest cho ingestion | JUnit + Testcontainers |
| Python logging | SLF4J + Logback |
| Metrics | Micrometer/Prometheus |

Java 21 là lựa chọn đề xuất để bắt đầu, không phải tổ hợp dependency đã được kiểm chứng. Chốt Maven dependency và JDK sau integration smoke test.

Không cần Spring Boot cho ingestion batch. Một Java CLI được đóng gói đúng cách sẽ nhẹ và đơn giản hơn một hệ thống microservices trong phạm vi dự án này.

## 6.2. Thiết kế module theo kiến trúc Ports and Adapters

Không nên chia thành quá nhiều microservice ngay. Sử dụng một Maven multi-module project:

```text
java/
├── pom.xml
├── shoplake-domain/
├── shoplake-contracts/
├── shoplake-generator/
├── shoplake-producer/
├── shoplake-ingestion/
├── shoplake-control/
├── shoplake-publisher/
├── shoplake-adapters/
│   ├── s3/
│   ├── iceberg/
│   ├── postgres/
│   └── trino/
└── shoplake-cli/
```

`domain` và `contracts` không phụ thuộc vào Airflow, Kubernetes hoặc SeaweedFS. Những thành phần giao tiếp với hệ thống bên ngoài nằm trong adapters.

Điều này giúp test logic nghiệp vụ mà không cần khởi động toàn bộ cluster.

## 6.3. Pipeline ingestion mới

1. **Discover manifests** — Chỉ chọn manifest hoàn tất
2. **Validate batch** — Schema, checksum, số dòng, giới hạn dữ liệu
3. **Persist Raw** — Lưu nguyên byte nguồn, bất biến
4. **Prepare ingestion commit** — Ghi commit intent và danh sách batch
5. **Build Parquet files** — Streaming writer, memory có giới hạn
6. **Commit Iceberg** — Atomic append trên bảng Bronze
7. **Reconcile & checkpoint** — Đối soát commit và cập nhật PostgreSQL

Kiến trúc cũ quy định validate toàn bộ tập lô đã chọn trước khi ghi. Tôi vẫn giữ nguyên tính chất này cho mỗi ingestion commit group, nhưng giới hạn group theo số byte, số batch và dung lượng spool. Không validate cả 10 triệu event rồi mới bắt đầu ingest.

## 6.4. Tách source batch khỏi Iceberg commit

Thiết kế hiện tại gắn:

```text
1 source batch = 1 Iceberg snapshot
```

Đối với dữ liệu liên tục, đây không phải lựa chọn tối ưu lâu dài.

Ví dụ:

```mermaid
flowchart TD
    subgraph V1[Thiết kế v1]
        A1[B01] --> C1[Commit]
        A2[B02] --> C2[Commit]
        A3[B03] --> C3[Commit]
        A4[B04] --> C4[Commit]
    end
    subgraph V2[Thiết kế v2]
        B1[B01] --> G[Commit group]
        B2[B02] --> G
        B3[B03] --> G
        B4[B04] --> G
        G --> C[1 Iceberg append commit]
    end
```

- Thiết kế v1: 4 batch — 4 snapshots dữ liệu
- Thiết kế v2: 4 batch — 1 Iceberg append commit

Mỗi source batch vẫn phải giữ danh tính, checksum và row count riêng. Commit group có ID, manifest và danh sách batch bất biến.

Iceberg Java API cho phép thêm nhiều data file vào cùng một append commit. ([Apache Iceberg™](https://iceberg.apache.org/)) Tuy nhiên, gom nhiều batch cần thiết kế lại logic đối soát, không đơn giản là thay API ghi file.

## 6.5. Quarantine và Poison Event

Hiện tại dữ liệu sai sẽ làm fail pipeline, nhưng chưa có cơ chế xử lý đầy đủ khi sự kiện sai đã nằm trong lịch sử và luôn làm cổng premerge/quality thất bại.

Tôi đề xuất bổ sung:

```text
s3://quarantine/
    dataset_id=.../
    received_date=.../
    error_code=.../
```

Cùng với bảng `ops.rejected_events`:

| Cột | Ý nghĩa |
|---|---|
| event_id | Event bị lỗi |
| batch_id | Lô nguồn |
| source_position | Vị trí nguồn nếu xác định được |
| error_code | Loại lỗi |
| error_stage | Công đoạn phát hiện |
| raw_uri | Dữ liệu để điều tra |
| resolution_status | Trạng thái xử lý |
| resolved_at | Thời điểm xử lý |

Không được tự động bỏ qua một event lỗi rồi tăng strict checkpoint. Muốn tiến qua một vị trí bị lỗi cần nhận lại dữ liệu đúng từ nguồn hoặc có quy trình resolution được kiểm soát và lưu audit.

# 7. Rearchitect Data Modeling — Raw, Bronze, Silver, Gold

## 7.1. Raw Zone

**Giữ lại Raw bất biến như hiện tại.**

Raw là nơi lưu dữ liệu nguyên bản, phục vụ replay, audit và tái xây dựng toàn bộ lakehouse.

Cấu trúc object đề xuất:

```text
s3://raw/
└── shoplake/
    └── dataset_id=standard-v2/
        ├── snapshot/
        │   └── snapshot_id=H100/
        └── cdc/
            └── received_date=2026-12-03/
                └── batch_id=B000001/
                    ├── events.jsonl
                    └── manifest.json
```

Dữ liệu nguồn không nên bị chỉnh sửa trực tiếp ở Raw. Nếu cần sửa nghiệp vụ, nguồn phát thêm correction event.

Cần có retention policy cho Raw và backup riêng. Snapshot Iceberg không thay thế được dữ liệu gốc.

## 7.2. Bronze Zone

Thiết kế hiện tại sử dụng một bảng Bronze chứa toàn bộ entity. Đây là quyết định có lý do: một batch có thể chứa nhiều loại entity và được ghi bằng một commit. ([TECHNICAL_SPECIFICATION.md](TECHNICAL_SPECIFICATION.md))

Tôi vẫn giữ bảng:

```text
bronze.events
```

Không vội tách thành năm bảng Bronze, vì sẽ làm phức tạp tính nhất quán của ingestion.

Tuy nhiên, cần bổ sung các cột có kiểu dữ liệu rõ ràng:

| Column | Data type |
|---|---|
| dataset_id | VARCHAR |
| event_id | VARCHAR |
| entity_type | VARCHAR |
| entity_id | VARCHAR |
| schema_version | INTEGER |
| source_version | BIGINT |
| source_position | BIGINT |
| transaction_id | VARCHAR |
| operation | VARCHAR |
| record_type | VARCHAR |
| occurred_at | TIMESTAMP WITH TIME ZONE |
| received_at | TIMESTAMP WITH TIME ZONE |
| ingested_at | TIMESTAMP WITH TIME ZONE |
| batch_id | VARCHAR |
| commit_group_id | VARCHAR |
| source_row | BIGINT |
| payload_json | VARCHAR |
| payload_hash | VARCHAR |
| source_uri | VARCHAR |

Giữ `payload_json` để truy vết, nhưng các trường được sử dụng thường xuyên trong filter, dedup, checkpoint và MERGE phải được lưu dưới dạng cột typed.

Cân nhắc tạo thêm bảng `staging.canonical_events` để lưu sự kiện đã parse và chuẩn hóa một lần, tránh chạy `json_extract` trên toàn bộ lịch sử Bronze mỗi lần biến đổi.

## 7.3. Silver Zone

Tôi đề xuất chia Silver thành hai nhóm: entity state và business facts.

```mermaid
flowchart TD
    subgraph E[Silver — Entity State]
        A1[silver_customers — Latest state]
        A2[silver_products — Latest state]
        A3[silver_orders — Latest state]
        A4[silver_order_items — Latest state]
        A5[silver_returns — Latest state]
    end
    subgraph F[Silver — Business Facts]
        F1[fct_orders]
        F2[fct_order_lines]
        F3[fct_returns]
        F4[fct_order_line_finance]
    end
    subgraph G[Gold — Data Marts]
        G1[mart_daily_sales]
        G2[mart_product_sales]
        G3[mart_customer_sales]
        G4[mart_return_analysis]
    end
    E --> F --> G
```

Không nhất thiết materialize tất cả facts ngay. Ưu tiên `fct_order_line_finance`, vì đây là model trực tiếp giải quyết việc một dòng hàng có nhiều khoản hoàn gây nhân đôi gross sales.

Về nghiệp vụ, nên giữ các ràng buộc hiện tại:

- Giá bán lấy tại thời điểm mua, không lấy giá hiện tại của Product.
- Refund chỉ được tính khi trạng thái là refunded.
- Mỗi `return_id` chỉ có một trạng thái hiện tại.
- Tổng refund không vượt quá giá trị và số lượng đã bán.
- Tombstone không được làm mất lịch sử nguồn.
- Customer hoặc Product bị xóa mềm phải có chính sách rõ ràng đối với giao dịch lịch sử.

Đặc biệt, cần xem xét lại quy tắc bắt buộc Order phải luôn tham chiếu Customer đang hoạt động. Trong hệ thống thực tế, việc khách đóng tài khoản không đồng nghĩa phải xóa hoặc vô hiệu hóa các đơn đã mua. Nên phân biệt `inactive`, `anonymized` và `deleted`, thay vì sử dụng một loại xóa mềm cho mọi nghiệp vụ.

## 7.4. Gold Zone — Data Mart

Tôi giữ hai báo cáo gốc để bảo toàn toàn bộ regression tests. Bổ sung các mart mới sau khi đường incremental ổn định.

| Data Mart | Grain | Chỉ số |
|---|---|---|
| `mart_daily_sales` | Ngày tạo đơn | Gross, refund, net, tỷ lệ hủy |
| `mart_product_sales` | Ngày + product | Doanh số, số lượng, tỷ lệ hoàn |
| `mart_customer_sales` | Customer | Số đơn, net sales, tổng hoàn |
| `mart_category_sales` | Ngày + category | Doanh số ngành hàng |
| `mart_return_analysis` | Ngày hoàn + product | Tỷ lệ và giá trị hoàn |
| `mart_customer_rfm` | Customer + as-of date | Recency, Frequency, Monetary |

Lưu ý `mart_return_analysis` theo ngày hoàn và `mart_daily_sales` theo ngày tạo đơn là hai góc nhìn nghiệp vụ khác nhau.

Không nên trộn chúng thành một chỉ số doanh thu.

# 8. Rearchitect dbt và Trino — ưu tiên cao nhất về hiệu năng

## 8.1. Tại sao vẫn sử dụng dbt?

Vì ShopLake sử dụng kiến trúc ELT:

```text
Extract
    ↓
Load vào Iceberg
    ↓
Transform bằng Trino SQL
```

Java không cần chịu trách nhiệm thực hiện các join, group by và aggregate nghiệp vụ. Những công việc đó nên để Trino thực hiện dưới sự quản lý của dbt.

dbt mang lại model dependency, SQL compilation, incremental materialization, data tests, documentation và lineage.

dbt-trino có hỗ trợ incremental MERGE; tuy nhiên, `unique_key` không tự bảo đảm uniqueness của dữ liệu trong Iceberg. ([dbt Developer Hub](https://docs.getdbt.com/reference/resource-configs/trino-configs))

**Sai lầm cần tránh là chỉ thêm `materialized='incremental'` rồi cho rằng pipeline đã incremental.**

Nếu câu SQL đầu vào vẫn đọc toàn bộ Bronze thì lượng dữ liệu quét có thể vẫn rất lớn.

## 8.2. Incremental Silver

Giả sử lakehouse đã có 10 triệu event.

Hệ thống nhận thêm 5.000 event.

### Phạm vi dữ liệu cần xử lý

| Phương án | Số event đầu vào |
|---|---:|
| V1 — quét toàn bộ lịch sử | 10.005.000 |
| V2 — delta đầu vào | 5.000 |

Minh họa số event đầu vào, không phải số byte đọc hay mức tăng tốc đã benchmark. V2 vẫn cần đọc dữ liệu đích và các khóa lịch sử liên quan.

Trình tự:

1. Cố định `W_start` và `W_end` cho processing run.
2. Đọc các event mới trong khoảng đã chọn.
3. Dedup và kiểm tra xung đột với dữ liệu đã được tiếp nhận.
4. Xác định các entity bị ảnh hưởng.
5. Chọn source version mới nhất của từng entity.
6. So sánh với version trong Silver hiện tại.
7. Chỉ MERGE những entity có version cao hơn.

Ví dụ SQL minh họa cho Orders:

```sql
MERGE INTO silver.orders AS target

USING staging.order_delta AS source

ON target.dataset_id = source.dataset_id
AND target.order_id = source.order_id

WHEN MATCHED
    AND source.source_version > target.source_version
THEN UPDATE SET
    status = source.status,
    source_version = source.source_version,
    updated_at = source.updated_at,
    deleted_at = source.deleted_at

WHEN NOT MATCHED
THEN INSERT (
    dataset_id,
    order_id,
    status,
    source_version,
    updated_at,
    deleted_at
)
VALUES (
    source.dataset_id,
    source.order_id,
    source.status,
    source.source_version,
    source.updated_at,
    source.deleted_at
);
```

Đây là mẫu logic rút gọn, chưa phải dbt model hoàn chỉnh.

Trino hỗ trợ các nhánh update, delete và insert trong `MERGE`. Nếu macro mặc định của adapter chưa đáp ứng điều kiện version cần thiết, phải lọc source đúng cách hoặc viết materialization/macro riêng đã qua test. (Trino 484 Documentation)

## 8.3. Duy trì Event Identity Index

Hiện tại, để kiểm tra một `event_id` đã từng xuất hiện hay chưa, pipeline có thể cần đối chiếu một phần lớn lịch sử Bronze.

Tôi đề xuất duy trì một bảng hoặc index:

```text
event_registry
```

Ràng buộc logic cần có:

```text
(dataset_id, event_id)
(dataset_id, source_position)        -- CDC
(dataset_id, entity_type, entity_id, source_version)
```

Lưu payload hash để phân biệt:

| Trường hợp | Xử lý |
|---|---|
| Cùng event ID, cùng hash | Redelivery hợp lệ |
| Cùng event ID, khác hash | Conflict |
| Cùng source position, khác event | Conflict |
| Cùng entity/version, khác nội dung | Conflict |
| Version cũ đến sau | Giữ lịch sử, không ghi đè Silver |

Có thể thử PostgreSQL unique indexes theo nhóm insert hoặc bảng Iceberg được tổ chức theo bucket, nhưng cần benchmark dung lượng và khả năng tra cứu. Không đưa toàn bộ dữ liệu phân tích vào PostgreSQL chỉ để giải quyết dedup.

Index chỉ được cập nhật theo protocol có đối soát với Bronze; không coi một index ghi thành công là bằng chứng Iceberg đã commit.

## 8.4. Incremental Gold bằng Affected Groups

Đây là thay đổi quan trọng nhất.

Giả sử đã có 365 ngày dữ liệu. Hôm nay nhận một refund 100.000 VND của đơn hàng tạo ngày 01/09/2026.

Không cần tính lại toàn bộ 365 ngày.

### Affected-date processing

```text
 1   2   3   4   5   6   7
 8   9  [10] 11  12  13  14
15  16  17  18  19  20  21
22  23  24  25  26  27  28
29  30  31  32  33  34  35
```

- `[10]`: Nhóm ngày bị ảnh hưởng
- Các nhóm còn lại: Không cần tính lại
- Trước refund: **250.000 ₫**
- Sau refund: **150.000 ₫**

Cần tính affected groups từ các thay đổi nghiệp vụ:

| Entity thay đổi | Phạm vi cần cập nhật |
|---|---|
| Customer đổi email | Silver customer, thường không ảnh hưởng sales |
| Order chuyển completed | Ngày tạo đơn và các product của đơn |
| Order chuyển cancelled hợp lệ | Ngày tạo đơn, tỷ lệ hủy |
| Return chuyển refunded | Order item, ngày tạo đơn, product |
| Return bị soft-delete | Khôi phục doanh số của nhóm tương ứng |
| Product đổi category | Các nhóm sử dụng category hiện tại |
| Product đổi list price | Không thay đổi giá của các giao dịch đã bán |

Phải lưu cả affected groups trước và sau cập nhật. Nếu một group trở thành rỗng sau correction, chỉ MERGE các group còn dữ liệu sẽ để lại bản ghi cũ sai.

Có hai cách xử lý: tạo delete marker cho group rỗng và thực hiện MERGE có nhánh DELETE, hoặc thực hiện replace phù hợp với transaction/recovery protocol.

Tôi ưu tiên tính lại đầy đủ dữ liệu của từng nhóm bị ảnh hưởng, thay vì cộng/trừ trực tiếp một delta tiền vào Gold. Phương án này dễ bảo đảm tính đúng hơn khi có duplicate, tombstone và retry.

## 8.5. Cấu trúc dbt mới

```text
dbt/
├── dbt_project.yml
├── models/
│   ├── staging/
│   │   ├── stg_event_delta.sql
│   │   ├── stg_customers.sql
│   │   ├── stg_products.sql
│   │   ├── stg_orders.sql
│   │   ├── stg_order_items.sql
│   │   └── stg_returns.sql
│   ├── intermediate/
│   │   ├── int_changed_entities.sql
│   │   ├── int_affected_orders.sql
│   │   ├── int_affected_groups.sql
│   │   └── int_refund_by_order_item.sql
│   ├── silver/
│   │   ├── silver_customers.sql
│   │   ├── silver_products.sql
│   │   ├── silver_orders.sql
│   │   ├── silver_order_items.sql
│   │   └── silver_returns.sql
│   └── marts/
│       ├── mart_daily_sales.sql
│       ├── mart_product_sales.sql
│       └── mart_customer_sales.sql
├── macros/
│   ├── source_checkpoint.sql
│   ├── merge_by_version.sql
│   └── merge_affected_groups.sql
├── snapshots/
├── tests/
└── analyses/
```

Không sử dụng dbt snapshots một cách máy móc. Bronze đã giữ lịch sử event; dbt snapshots chỉ nên dùng khi thật sự cần một dimension theo kiểu SCD2 hoặc lịch sử trạng thái phục vụ truy vấn.

# 9. Tối ưu Apache Iceberg

## 9.1. Partition Strategy

Technical Specification hiện tại không partition các bảng vì MVP chỉ có 10.000 đơn. Quyết định đó hợp lý với quy mô ban đầu, nhưng cần xem lại ở v2.

Tôi đề xuất các partition ứng viên:

| Table | Partition ứng viên |
|---|---|
| Bronze events | Ngày ingest hoặc received date |
| Canonical CDC events | Bucket theo entity ID hoặc khoảng source position |
| Silver orders | Month of order_created_date |
| Silver order items | Bucket(order_id) hoặc tháng tạo đơn nếu denormalize |
| Silver returns | Bucket(order_item_id) |
| Silver customers | Không partition lúc đầu |
| Silver products | Không partition |
| Gold daily sales | Không partition |
| Gold product sales | Month of order_created_date nếu đủ lớn |

Không nên partition theo `customer_id`, `order_id`, `product_id` bằng identity partition vì cardinality cao có thể sinh quá nhiều partition nhỏ.

Các partition trên là giả thuyết tối ưu. Phải kiểm tra bằng query plan, file statistics, bytes scanned và chi phí MERGE trên dữ liệu thực tế.

## 9.2. Small Files Problem

Một nguồn liên tục với nhiều batch nhỏ sẽ tạo nhiều data file và metadata.

### Mô phỏng số lượng commit

Giả định phát liên tục và mỗi batch đầy tương ứng một Iceberg append commit, chưa có giới hạn thời gian đóng lô.

- Producer throughput: 50 EPS / 200 EPS / 500 EPS / 1000 EPS.
- Số event mỗi batch: 25.000.

Kết quả tại lựa chọn mặc định 200 EPS:

| Chỉ số | Giá trị |
|---|---:|
| Event/ngày | 17.280.000 |
| Commit/ngày xấp xỉ | 692 |
| Thời gian đầy batch | 125 giây |
| Raw/ngày, 500 byte/event | 8,64 GB |

Chưa tính duplicate, metadata, dữ liệu các tầng khác, nén và replication.

Vì vậy, cần một maintenance pipeline riêng.

Trino Iceberg connector có các thủ tục tối ưu file, manifest, expire snapshot và dọn orphan file. (Trino 484 Documentation)

Ví dụ:

```sql
ALTER TABLE lakehouse.v2_bronze.events
EXECUTE optimize;
```

```sql
ALTER TABLE lakehouse.v2_bronze.events
EXECUTE expire_snapshots(
    retention_threshold => '14d'
);
```

Không nên bật xóa snapshot hoặc orphan files ngay lập tức. Phải có chính sách bảo vệ snapshot đang phục vụ báo cáo, đang được dùng để replay hoặc thuộc commit chưa xác định kết quả.

Thông số khởi điểm để thử nghiệm:

| Hạng mục | Giá trị đề xuất |
|---|---|
| Parquet compression | ZSTD |
| Target data file size | 128 MB, điều chỉnh theo đo đạc |
| Source batch | Tối đa 25.000 dòng/32 MiB như spec |
| Commit grouping | Theo byte, số batch và thời gian |
| Compaction | Khi tỷ lệ small files vượt ngưỡng đã đặt |
| Snapshot retention | Thử 14–30 ngày sau khi có backup và pinning |
| Orphan cleanup | Chỉ sau khi xác định commit an toàn |

# 10. Rearchitect PostgreSQL Control Plane

PostgreSQL hiện có `ingestion_batches` và `pipeline_runs`. Hai bảng này là nền tảng tốt, nhưng v2 cần bổ sung các trạng thái bền vững để xử lý liên tục.

| Bảng | Trách nhiệm |
|---|---|
| `ops.datasets` | Dataset và source configuration |
| `ops.source_batches` | Manifest, checksum, expected rows |
| `ops.commit_groups` | Danh sách batch thuộc commit |
| `ops.commit_attempts` | Commit intent và kết quả đối soát |
| `ops.pipeline_runs` | Vòng đời pipeline |
| `ops.stage_runs` | Trạng thái từng stage |
| `ops.checkpoints` | Producer/ingest/applied/published position |
| `ops.source_gaps` | Vị trí nguồn còn thiếu |
| `ops.writer_ownership` | Quyền sở hữu, heartbeat, generation |
| `ops.publications` | Manifest, snapshot IDs và W |
| `ops.rejected_events` | Dữ liệu lỗi và resolution |

Danh sách này là logical schema; có thể gộp các bảng đơn giản ở v2.0, không cần xây toàn bộ hệ thống metadata phức tạp ngay.

## 10.1. State Machine

```mermaid
flowchart TD
    C[CREATED] --> V[VALIDATED]
    V --> B[BRONZE_COMMITTED]
    B --> S[SILVER_APPLIED]
    S --> G[GOLD_APPLIED]
    G --> P[REPORT_PROMOTED]
    P --> D[SUCCEEDED]
    B -.-> R[RECOVERY REQUIRED]
    S -.-> R
    R -.-> F[FAILED]
```

Trạng thái phải phản ánh kết quả đã được xác minh, không chỉ phản ánh task đã chạy xong.

Tình huống nguy hiểm nhất là:

```text
Java gửi request commit Iceberg
→ Iceberg đã commit
→ Kết nối mạng bị ngắt
→ Java không biết commit thành công hay chưa
```

Không được lập tức append lại.

Cần chuyển sang trạng thái `COMMIT_UNKNOWN`, đối soát snapshot, commit group và dữ liệu thực tế trước khi retry. Với trường hợp kết quả commit chưa xác định, việc xóa các file vừa ghi cũng không an toàn. (iceberg.apache.org)

## 10.2. Writer Ownership

Tôi đồng ý giữ một writer cho mỗi warehouse trong giai đoạn đầu.

Cần bổ sung `owner_generation` và heartbeat để quản lý các run bị mất kết nối. Mọi stage phải xác thực ownership trước khi ghi.

Tuy nhiên, kiểm tra generation trong PostgreSQL không tự động ngăn được một Trino query hoặc Iceberg commit cũ đang thực thi. Vì vậy, cơ chế takeover cần xác minh writer cũ đã dừng và query cũ đã kết thúc hoặc bị hủy; nếu chưa thể chứng minh, không được cho writer mới chạy.

Không chuyển sang lease tự động theo timeout đơn thuần.

# 11. Rearchitect Airflow

Airflow hiện tại có daily và replay. Kiến trúc đó phù hợp với MVP, nhưng chưa phù hợp với nguồn phát liên tục.

Tôi đề xuất bốn DAG chính.

### shoplake_bootstrap

Chạy thủ công khi tạo dataset/warehouse mới

```text
Initialize → Snapshot → Ingest → Validate → Build → Publish
```

### shoplake_incremental

Chạy định kỳ, bắt đầu thử với chu kỳ 5 phút

```text
Discover → Claim → Ingest → Freeze W → Prepare Delta → dbt Silver → Quality → dbt Gold → Publish → Finalize
```

### shoplake_replay

Chạy thủ công theo dataset và processing range

```text
Select Range → Replay/Recover → Reconcile → Verify → Publish nếu được phép
```

### shoplake_maintenance

Chạy khi đạt ngưỡng bảo trì hoặc theo lịch riêng

```text
Check Files → Compact → Snapshot Policy → Backup → Health Check
```

Không tạo một Airflow task cho mỗi event, hoặc thậm chí mỗi source batch nhỏ. Airflow chỉ điều phối ở cấp processing window/commit group.

Giữ LocalExecutor + KubernetesPodOperator. KubernetesExecutor không phải điều kiện bắt buộc để sử dụng KubernetesPodOperator. ([airflow.apache.org](https://airflow.apache.org/docs/apache-airflow-providers-cncf-kubernetes/stable/operators.html))

Lưu ý Airflow pool một slot thường kiểm soát số task đang chạy, không tự động khóa toàn bộ vòng đời một DAG run. Hai DAG vẫn có thể xen kẽ nhau giữa các task. PostgreSQL owner mới là cơ chế khóa xuyên suốt pipeline.

Lịch 5 phút chỉ là giá trị khởi điểm. Nếu xử lý một micro-batch mất hơn 5 phút liên tục, phải điều chỉnh chu kỳ, lượng delta, hoặc tối ưu pipeline.

Không nên nâng cấp major version Airflow đồng thời với migration Java và incremental SQL. Tách việc nâng cấp version thành một milestone riêng để dễ khoanh vùng lỗi.

# 12. Rearchitect Kubernetes Infrastructure

## 12.1. Cluster hiện tại

Theo K3D_LAB, bạn đang sử dụng k3d với một server, hai agent, StorageClass `local-path` và Trino một node. Airflow DAG processor từng gặp OOM ở mức 512 MiB, nên được nâng giới hạn lên 1536 MiB. ([K3D_LAB.md](K3D_LAB.md))

Tôi đề xuất giữ topology này trong giai đoạn phát triển.

### K3D SHOPLAKE — PROPOSED LAB TOPOLOGY

```mermaid
flowchart TD
    subgraph H[Docker Desktop / Windows host]
        subgraph S[server-0]
            CP[K3s Control Plane: API · Scheduler · Controllers]
        end
        subgraph A[agent-0]
            PG[PostgreSQL + PVC]
            SW[SeaweedFS + PVC]
            LK[Lakekeeper]
            AF[Airflow]
        end
        subgraph B[agent-1]
            TR[Trino]
            JP[Java Producer]
            JI[Java Ingestion Pods]
            DB[dbt / Publisher Pods]
        end
        CP --> A
        CP --> B
        NET[ClusterIP Services · DNS · Secrets · ConfigMaps]
    end
```

Phân bổ workload minh họa. Hai agent dùng chung tài nguyên vật lý của laptop, không tạo thêm RAM hay CPU.

Không ép toàn bộ workload vào một agent bằng nodeSelector cứng nếu không có yêu cầu lưu trữ hoặc cách ly workload. Sử dụng requests/limits và node affinity phù hợp để Kubernetes có thể lập lịch.

## 12.2. Loại Kubernetes Resource cho từng thành phần

| Thành phần | Kubernetes Resource |
|---|---|
| PostgreSQL | StatefulSet hoặc operator ở môi trường nâng cao |
| SeaweedFS | StatefulSet/Deployment tùy thành phần lưu trữ |
| Lakekeeper | Deployment |
| Trino | Deployment |
| Java Producer | Deployment |
| Java Snapshot Generator | Job |
| Java Historical Generator | Job |
| Java Ingestion | Pod do KPO quản lý |
| dbt Runner | Pod do KPO quản lý |
| Publisher | Pod do KPO quản lý |
| Airflow | Helm chart |
| Dashboard | Deployment |
| Bootstrap warehouse | Job |
| Maintenance | Airflow task pod |
| Cấu hình | ConfigMap |
| Credential | Secret |

Tôi đặc biệt muốn sửa quy trình bootstrap hiện tại.

Thay vì phải mở hai terminal port-forward SeaweedFS và Lakekeeper, chạy bootstrap Python từ host, cập nhật `host.env` rồi restart Trino thủ công, hãy đóng gói bootstrap thành một Kubernetes Job sử dụng Service DNS nội bộ.

Job cần idempotent và có khả năng phát hiện bucket/warehouse đã tồn tại.

## 12.3. Ngân sách RAM cho laptop 16 GB

Đây là giới hạn rất quan trọng. Không nên chạy Trino distributed nhiều worker, Kafka, Flink, Spark và toàn bộ lakehouse trên cùng máy ngay lập tức.

### Ngân sách RAM thử nghiệm

Giới hạn ứng viên cho lab tiết kiệm RAM, chưa được kiểm chứng bằng benchmark.

| Workload | RAM |
|---|---:|
| Trino | 3.5 GiB |
| Airflow | 2.5 GiB |
| Java task đang chạy | 1.25 GiB |
| PostgreSQL | 0.75 GiB |
| SeaweedFS | 0.75 GiB |
| Lakekeeper | 0.5 GiB |
| Java Producer | 0.5 GiB |
| Dashboard | 0.25 GiB |
| **Tổng ngân sách workload** | **10 GiB** |

Chưa gồm toàn bộ overhead của k3s, containerd, Docker Desktop, WSL2 và Windows. Tắt dashboard/producer hoặc chạy các stage tuần tự nếu không đủ RAM.

Phải kiểm tra cả JVM heap và non-heap memory. Giới hạn pod 1 GiB không có nghĩa được đặt `-Xmx1g`.

Các cấu hình Trino và Java chỉ được chốt sau khi đo peak RSS, memory working set, heap và GC.

## 12.4. Persistence và Backup

`local-path` phù hợp cho lab, nhưng không tương đương distributed storage hoặc HA. Local persistent storage gắn với node chứa dữ liệu; khi node gặp sự cố, workload có thể không di chuyển cùng dữ liệu sang node khác. (Kubernetes)

Cần kiểm chứng riêng bốn tình huống:

| Sự cố | Kỳ vọng |
|---|---|
| Pod restart | Dữ liệu còn nguyên |
| Node container restart | Dữ liệu còn nếu volume vẫn tồn tại |
| Xóa toàn bộ k3d cluster | Chỉ phục hồi được nếu có dữ liệu ngoài cluster hoặc backup |
| Mất ổ đĩa laptop | Cần backup ngoài máy |

Mỗi lần backup cần bảo đảm tính nhất quán giữa PostgreSQL catalog, ops metadata và các object Iceberg. Không chỉ dump PostgreSQL rồi coi đó là backup lakehouse.

# 13. Rearchitect Serving Layer

Hiện tại Streamlit đọc CSV thông qua manifest/checksum. Đây là một thiết kế tốt về tính nhất quán, vì người dùng không đọc Gold trong lúc đang bị cập nhật.

Tuy nhiên, v1 đã có 170.663 dòng trong báo cáo sản phẩm dù mới sử dụng 500 SKU. ([README.md](README.md)) Khi tăng lên 10.000 SKU, lượng dữ liệu báo cáo tiềm năng sẽ lớn hơn đáng kể.

Việc export toàn bộ Gold thành CSV sau mỗi micro-batch có thể trở thành bottleneck mới.

Tôi đề xuất ba giai đoạn:

| Giai đoạn | Serving Architecture |
|---|---|
| V2.0 | Giữ CSV bất biến + Streamlit |
| V2.1 | Báo cáo Parquet phân chia theo nhóm ngày, manifest tham chiếu phần không đổi |
| V2.2 | Serving API truy vấn các snapshot Gold đã được công bố |

Manifest publication mới cần chứa:

```json
{
  "publication_id": "pub-000123",
  "dataset_id": "shoplake-standard-v2",
  "pipeline_run_id": "run-000123",
  "source_checkpoint": 5100101,
  "status": "PUBLISHED",
  "tables": {
    "mart_daily_sales": {
      "snapshot_id": 123456789
    },
    "mart_product_sales": {
      "snapshot_id": 987654321
    }
  },
  "published_at": "2026-12-03T08:05:00Z"
}
```

Các snapshot ID ở đây chỉ là giá trị minh họa.

Một Iceberg snapshot chỉ đại diện cho trạng thái của một bảng. Do đó, lưu tập snapshot ID của nhiều bảng trong một publication manifest giúp consumer truy vấn đúng tập dữ liệu đã được kiểm tra, thay vì truy vấn ngẫu nhiên phiên bản mới nhất của từng bảng.

Con trỏ `latest.json` cần có cơ chế kiểm tra phiên bản trước khi cập nhật, chẳng hạn conditional write nếu SeaweedFS phiên bản đang dùng hỗ trợ đúng semantics. Nếu không, tiếp tục sử dụng single publisher và ownership protocol, hoặc chuyển publication pointer sang PostgreSQL với transaction.

Retry cũ tuyệt đối không được ghi đè publication mới hơn.

## Có nên dùng Spring Boot và React?

**Chưa nên trong v2.0.**

Spring Boot sẽ hữu ích khi cần xây REST API, authentication, server-side pagination, caching và query service. React + TypeScript phù hợp khi dashboard cần trải nghiệm người dùng phức tạp.

Hiện tại, đó không phải bottleneck chính của một Data Engineering Project.

# 14. Có nên bổ sung Kafka, Spark hoặc Flink?

Đây là phần quan trọng trong việc chọn kiến trúc cho ShopLake, vì thêm càng nhiều công nghệ không đồng nghĩa dự án càng tốt.

| Công nghệ | Quyết định | Lý do |
|---|---|---|
| Kafka | Tùy chọn cho v2.2 trở lên | Khi cần durable event log, nhiều consumer độc lập hoặc streaming ingestion |
| Debezium | Tùy chọn cho v2.2 | Mô phỏng CDC từ PostgreSQL nguồn thực |
| Spark | Chưa thêm | Trino đủ để thử các transformation SQL hiện tại |
| Flink | Chưa thêm | Chưa có yêu cầu stateful stream processing dưới giây |
| Redis | Chưa thêm | Không có nhu cầu cache rõ ràng |
| ClickHouse | Chưa thêm | Iceberg/Trino đang đảm nhiệm analytics |
| Airflow | Giữ | Batch, micro-batch, replay và maintenance |
| dbt | Giữ | Quản lý transformation SQL và data quality |

## Hai hướng Data Source có thể xây

### Phương án A — triển khai trước

```mermaid
flowchart TD
    P[Java Producer] --> L[SeaweedFS Landing] --> I[Java Ingestion → Iceberg]
```

File-based micro-batch, phù hợp laptop và stack hiện tại.

### Phương án B — mở rộng sau

```mermaid
flowchart TD
    S[Java Ecommerce Simulator] --> P[PostgreSQL OLTP] --> D[Debezium → Kafka] --> I[Java Consumer → Raw → Iceberg]
```

Database CDC, có nguồn OLTP thực và hỗ trợ mở rộng nhiều consumer.

Phương án B gần với hệ thống nguồn thực tế hơn. Java không chỉ sinh JSON mà mô phỏng một ứng dụng ecommerce ghi transaction vào PostgreSQL, sau đó Debezium thu thập các thay đổi.

Nhưng trước khi làm B, cần hoàn thành A. Nếu không, bạn sẽ phải debug đồng thời Kafka, CDC, Java, Iceberg, Trino, dbt và Kubernetes, trong khi chưa biết lỗi nằm ở đâu.

# 15. Rearchitect Observability

Một dự án DE cần trả lời được không chỉ câu hỏi "pipeline có chạy thành công không?", mà còn "nó đang chậm ở đâu và vì sao?".

## 15.1. Metrics bắt buộc

| Layer | Metrics |
|---|---|
| Producer | Events/sec, spool bytes, publish failures |
| Ingestion | Rows/sec, validation failures, duplicate rate |
| Iceberg | Commit latency, commit failures, file size, snapshot count |
| Control plane | Source gap age, backlog, checkpoint lag |
| Trino | Query duration, bytes scanned, memory, blocked time |
| dbt | Model duration, rows affected, test failures |
| Airflow | DAG duration, retries, failed tasks, queue time |
| Kubernetes | CPU, RAM, OOMKilled, restart count |
| Data Quality | Invalid schema, orphan, conflict, reconciliation failures |
| Serving | Publication latency, report freshness |

Nên ghi structured JSON logs chứa `dataset_id`, `run_id`, `batch_id`, `commit_group_id` và checkpoint.

Không sử dụng event ID, run ID hoặc customer ID làm Prometheus label có cardinality không giới hạn. Những ID đó phù hợp hơn với log hoặc trace.

## 15.2. Monitoring Dashboard mục tiêu

### ShopLake Operations — Mockup

| Metric | Value | Unit |
|---|---:|---|
| Source throughput | 200 | events/sec |
| Ingestion throughput | 240 | events/sec |
| Pending events | 8.200 | Backlog |
| Publication lag | 95s | p95 |

**Backlog theo thời gian**

```text
         ╭╮
        ╱  ╲
      ╭╯    ╲
    ╭╯       ╲
───╯          ╰────────
00:00    00:30    01:00
```

| Component | Status |
|---|---|
| Bronze ingestion | Healthy |
| Silver transformation | Healthy |
| Gold publication | Healthy |
| Data quality | Passed |

Tất cả số liệu trong mockup là giả định để minh họa dashboard, không phải kết quả đo ShopLake.

# 16. Rearchitect Performance Testing

File REARCHITECTURE_PLAN đã đề cập việc đo v1/v2 trên cùng cấu hình. Đây là hướng chính xác và nên giữ.

Tuy nhiên, cần xây dựng benchmark matrix cụ thể hơn.

## 16.1. Các profile dữ liệu

| Profile | Customer | Orders | Mục đích |
|---|---:|---:|---|
| Tiny | 5 | 3 | Regression và correctness |
| Development | 1.000 | 10.000 | Phát triển hằng ngày |
| Pilot | 10.000 | 100.000 | Integration benchmark |
| Standard | 100.000 | 1.000.000 | Nghiệm thu v2 |
| Large | 500.000 | 5.000.000 | Kiểm tra scaling trên máy đủ tài nguyên |
| Stress | 1.000.000 | 20.000.000 | Môi trường server/cloud |

Không cần chạy 10 triệu event mỗi khi sửa một dòng Java.

## 16.2. Throughput và dung lượng

### Data Volume Calculator

| Tham số | Giá trị mặc định |
|---|---:|
| Events / giây | 200 |
| Kích thước trung bình | 500 bytes |
| Thời gian phát | 24 giờ |
| Tổng số event | 17.280.000 |
| Dung lượng JSONL thô ước tính | 8,64 GB |

Giả định tốc độ phát không đổi, chưa nén, không tính các tầng Raw/Bronze/Silver khác, bản sao và metadata.

## 16.3. Tiêu chí tải đề xuất

| Scenario | Rate | Thời lượng thử | Event phát |
|---|---:|---:|---:|
| Normal | 50 EPS | 60 phút | 180.000 |
| Peak | 200 EPS | 30 phút | 360.000 |
| Stress A | 500 EPS | 10 phút | 300.000 |
| Stress B | 1.000 EPS | 5 phút | 300.000 |

Tiêu chí ứng viên ban đầu: normal load có p95 publication lag dưới 10 phút; peak load xả hết backlog trong 30 phút sau cửa sổ tải; stress load không mất dữ liệu, không OOM và có khả năng xả backlog trong khoảng thời gian xác định trước.

Đây là mục tiêu thử nghiệm, không phải SLA đã đạt.

## 16.4. Benchmark công bằng

Cần tách bốn experiment:

| Experiment | Mục tiêu |
|---|---|
| Python vs Java Generator | Đo EPS, CPU và RAM khi sinh cùng dataset |
| PyIceberg vs Java Iceberg | Đo ingestion trên cùng schema, batch, storage |
| Full Scan vs Incremental Silver | Đo lượng lịch sử quét và thời gian xử lý delta |
| Full Refresh vs Affected-group Gold | Đo hiệu quả khi chỉ có vài nhóm bị thay đổi |

Mỗi lần benchmark phải ghi dataset, seed, resource limits, concurrency, warm/cold run, phiên bản công nghệ, số file và snapshot. Nên chạy lặp ít nhất ba lần để xem độ biến động.

Không dùng kết quả v1 trên kind có gián đoạn để so trực tiếp với một lần chạy v2 trên k3d rồi tuyên bố Java nhanh hơn bao nhiêu lần.

# 17. Rearchitect Testing Strategy

TEST_PLAN hiện tại rất chi tiết với 104 test case tương ứng T001–T100 và các nhóm S01–S04. Tôi không đề xuất xóa chúng.

Cần giữ test v1 làm regression suite và bổ sung suite mới cho các đảm bảo v2.

## 17.1. Test Pyramid

```text
                      /\
                     /  \
                    / E2E\
                   /______\
                  /        \
                 /Integration\
                /    Tests    \
               /________________\
              / Iceberg · S3 ·   \
             / Trino · PostgreSQL \
            /______________________\
           / Unit & Contract Tests  \
          / Java · Schema · Business \
         /       rules · SQL          \
        /______________________________\

Fault injection · Replay · Oracle · Performance
```

## 17.2. Các test còn thiếu hoặc cần mở rộng

| ID đề xuất | Test case | Expected |
|---|---|---|
| V201 | Java và Python đọc cùng fixture | Cùng canonical hash và schema semantics |
| V202 | Overflow quantity × price | Từ chối hoặc tính chính xác |
| V203 | Hai event có cùng source position nhưng khác ID | Conflict |
| V204 | Snapshot thiếu batch cuối | Không công bố snapshot |
| V205 | Snapshot và CDC giao xen kẽ | Không áp CDC sai ranh giới H |
| V206 | Transaction nhiều entity chưa đủ event | Không tiến strict checkpoint qua transaction |
| V207 | Source gap tồn tại lâu | Gap được phát hiện và cảnh báo |
| V208 | Crash sau ghi Parquet, trước commit | Retry không tạo dữ liệu trùng |
| V209 | Mất response sau commit | Reconcile trước khi append |
| V210 | Crash sau Silver, trước Gold | Phục hồi đúng affected groups |
| V211 | Crash giữa hai bảng Gold | Không công bố trạng thái dở dang |
| V212 | Group trở thành rỗng | Gold không giữ dữ liệu cũ |
| V213 | Producer restart khi gửi batch | Giữ ID và byte/checksum |
| V214 | Hai writer chạy chồng | Writer trái phép bị chặn |
| V215 | Writer cũ mất ownership nhưng query còn chạy | Không takeover thiếu an toàn |
| V216 | Retry publication cũ | Không làm con trỏ lùi |
| V217 | Compaction chạy cùng ingestion | Phối hợp an toàn, không mất dữ liệu |
| V218 | Snapshot expiration với report đang sử dụng | Không phá publication |
| V219 | Restore PostgreSQL + object storage | Tái hiện báo cáo tại checkpoint |
| V220 | Replay toàn bộ nguồn v2 | Khớp oracle tại cùng W |
| V221 | Disk/spool đầy | Backpressure, không mất event |
| V222 | Transaction update nhiều version đảo thứ tự | Silver giữ version đúng |
| V223 | Parent soft-delete/anonymization | Áp đúng chính sách nghiệp vụ |
| V224 | Thay đổi category hiện tại | Cập nhật các nhóm bị ảnh hưởng |
| V225 | Cùng dataset nhưng khác generator config | Không trộn nguồn ngoài ý muốn |
| V226 | Clock skew và timestamp precision | Cohort và checksum đúng |

## 17.3. Giữ Python Oracle

Tôi phản đối việc chuyển Oracle sang Java chỉ vì production ingestion đã sử dụng Java.

Oracle Python độc lập sẽ giảm nguy cơ production implementation và test implementation mắc cùng một lỗi.

Oracle cũng phải được tối ưu bộ nhớ cho 10 triệu event, chẳng hạn sử dụng SQLite hoặc một thuật toán xử lý theo luồng độc lập. Không để oracle gọi lại SQL production rồi sử dụng chính kết quả đó làm expected.

# 18. Đánh giá riêng hai file dependency lock

Tôi đã đối chiếu cả hai file.

Windows lock sử dụng SHA-256 và bao gồm dependency cho pytest, setuptools, wheel. Linux lock chủ yếu là danh sách package pin phiên bản, không có hash.

Một số phiên bản khác nhau:

| Package | Windows | Linux |
|---|---|---|
| boto3 | 1.43.114 | 1.43.114 |
| botocore | 1.43.114 | 1.43.117 |
| cachetools | 7.2.3 | 7.2.4 |
| certifi | 2026.10.18 | 2026.10.19 |
| PyArrow | 26.0.0 | 26.0.0 |
| PyIceberg | 0.12.0 | 0.12.0 |
| s3transfer | 0.19.2 | 0.19.3 |
| tzlocal | 5.4.4 | 5.4.5 |

Sự khác biệt giữa Windows development lock và Linux runtime lock không nhất thiết là lỗi. Tuy nhiên, cần giải thích dependency group, resolver version, Python platform và lý do khác patch version.

Tôi chưa thực hiện cài đặt hai môi trường hoặc kiểm tra package registry, nên chưa thể kết luận các tổ hợp dependency này thực sự tương thích.

Khi chuyển ingestion sang Java, nên chia dependency theo trách nhiệm:

```text
java/pom.xml

requirements/
├── oracle-py312.lock
├── dbt-py312.lock
├── airflow-py312.lock
└── dashboard-py312.lock
```

Giữ ingestion lock cũ phục vụ tái lập v1 và benchmark migration. Không xóa cho đến khi đã hoàn thành cutover.

Bổ sung Maven Wrapper, Maven Enforcer, exact dependency versions, container image digest, dependency scanning, SBOM và CI test. Các Python lock dành cho production cũng nên có hash nếu quy trình đóng gói hỗ trợ.

# 19. Cấu trúc Repository đề xuất

Tôi sẽ tổ chức lại toàn bộ repository như sau:

```text
shoplake/
│
├── README.md
├── Makefile
├── .env.example
├── .gitignore
│
├── contracts/
│   ├── schemas/
│   │   ├── v1/
│   │   └── v2/
│   ├── examples/
│   └── canonicalization.md
│
├── java/
│   ├── pom.xml
│   ├── shoplake-domain/
│   ├── shoplake-contracts/
│   ├── shoplake-generator/
│   ├── shoplake-producer/
│   ├── shoplake-ingestion/
│   ├── shoplake-control/
│   ├── shoplake-publisher/
│   ├── shoplake-adapters/
│   └── shoplake-cli/
│
├── dbt/
│   ├── models/
│   │   ├── staging/
│   │   ├── intermediate/
│   │   ├── silver/
│   │   └── marts/
│   ├── macros/
│   ├── tests/
│   └── dbt_project.yml
│
├── airflow/
│   └── dags/
│       ├── shoplake_bootstrap.py
│       ├── shoplake_incremental.py
│       ├── shoplake_replay.py
│       └── shoplake_maintenance.py
│
├── oracle/
│   ├── src/
│   └── tests/
│
├── dashboard/
│   ├── app.py
│   └── components/
│
├── fixtures/
│   ├── v1/
│   ├── v2/
│   └── fault_cases/
│
├── configs/
│   ├── profiles/
│   │   ├── tiny.yaml
│   │   ├── development.yaml
│   │   ├── pilot.yaml
│   │   ├── standard.yaml
│   │   └── stress.yaml
│   └── application/
│
├── infra/
│   ├── compose/
│   ├── k3d/
│   ├── helm/
│   ├── k8s/
│   │   ├── base/
│   │   └── overlays/
│   │       ├── lab/
│   │       └── production/
│   ├── postgres/migrations/
│   ├── trino/catalog/
│   └── scripts/
│
├── monitoring/
│   ├── prometheus/
│   └── grafana/
│
├── benchmarks/
│   ├── scenarios/
│   ├── scripts/
│   └── reports/
│
├── tests/
│   ├── integration/
│   ├── acceptance/
│   ├── fault_injection/
│   └── performance/
│
├── requirements/
├── docker/
│
├── docs/
│   ├── ARCHITECTURE.md
│   ├── TECHNICAL_SPECIFICATION.md
│   ├── REARCHITECTURE_PLAN.md
│   ├── PRODUCT_ROADMAP.md
│   ├── TEST_PLAN.md
│   ├── DATA_MODEL.md
│   ├── DATA_CONTRACTS.md
│   ├── RUNBOOK.md
│   ├── VERSIONS.md
│   └── adr/
│
└── .github/workflows/
```

Các thư mục monitoring, benchmarks và production overlay chỉ cần được tạo khi triển khai milestone tương ứng.

Không tạo toàn bộ cây thư mục rỗng chỉ để project trông lớn hơn.

# 20. Đề xuất sửa cụ thể từng file bạn gửi

| File | Nội dung cần sửa |
|---|---|
| `README.md` | Viết lại phần giới thiệu theo incremental ELT; phân biệt kiến trúc v1/v2; thêm quickstart và benchmark đã xác minh |
| `TECHNICAL_SPECIFICATION.md` | Tách đặc tả v1 lưu trữ khỏi spec v2; bổ sung transaction boundary, checkpoint semantics, Java contracts, affected-group processing, recovery protocol |
| `REARCHITECTURE_PLAN.md` | Đổi thứ tự triển khai, ưu tiên correctness và incremental processing trước những rewrite không cần thiết |
| `PRODUCT_ROADMAP.md` | Giữ T001–T100 là lịch sử; mở các milestone v2 riêng thay vì gói toàn bộ vào S01–S04 |
| `TEST_PLAN.md` | Bổ sung fault matrix, cross-runtime compatibility, checkpoint gap, backup restore và performance gates |
| `K3D_LAB.md` | Chuyển bootstrap thành Job, chuẩn hóa resource profiles, deployment CLI, persistence, observability và recovery |
| `requirements-ingestion-linux-py312.lock` | Ghi rõ resolver/platform, khóa hash khi có thể; lưu làm dependency của v1 |
| `requirements-ingestion-win-py312.lock` | Giữ làm baseline v1; không sử dụng cho Linux; bổ sung kiểm thử reproducibility |

Một vấn đề chung của tài liệu hiện tại là các nội dung từ thời điểm lập MVP tháng 10, kết quả nghiệm thu và kế hoạch mới tháng 12 cùng tồn tại trong một số file.

Điều này khiến người đọc khó phân biệt nội dung nào đã implement, nội dung nào là lịch sử và nội dung nào mới ở mức đề xuất.

Tôi đề xuất chuẩn hóa trạng thái:

| Trạng thái | Ý nghĩa |
|---|---|
| PROPOSED | Mới thiết kế |
| ACCEPTED | Đã duyệt kiến trúc |
| IMPLEMENTED | Đã có code |
| VERIFIED | Đã có test/bằng chứng |
| DEPRECATED | Không dùng cho phiên bản mới |

Đồng thời sử dụng Architecture Decision Records (ADR):

```text
ADR-001 Keep SeaweedFS
ADR-002 Adopt Java for Ingestion
ADR-003 Keep dbt and Trino
ADR-004 Source Checkpoint Semantics
ADR-005 Incremental Silver
ADR-006 Affected-group Gold
ADR-007 Iceberg Commit Grouping
ADR-008 Publication Consistency
ADR-009 Single-writer Recovery Protocol
ADR-010 Kubernetes Deployment Profiles
```

# 21. Roadmap tái kiến trúc mới

Tôi không khuyến khích bạn giao toàn bộ yêu cầu rewrite cho coding agent cùng một lúc. Thay vào đó, chia thành các giai đoạn có acceptance gate.

### ShopLake v2 — Implementation Roadmap

Đánh dấu milestone đã hoàn thành sau khi vượt qua acceptance gate.

**0/8**

- [ ] **R0 — Baseline & Architecture Decisions (6h)** — Đóng băng v1, tái nghiệm thu trên k3d, chốt contracts, checkpoint và resource budget.
- [ ] **R1 — Java Foundation & Compatibility (12h)** — Maven modules, CLI, schema reader, Java Iceberg writer, fixture v1.
- [ ] **R2 — Incremental Engine (18h)** — Delta processing, event registry, version-aware Silver, affected-group Gold.
- [ ] **R3 — Data Source V2 (14h)** — Customer, snapshot, historical CDC, deterministic generation và oracle.
- [ ] **R4 — Continuous Producer & Recovery (14h)** — Spool, backpressure, cursor, gap, transaction boundary và commit grouping.
- [ ] **R5 — Airflow & Kubernetes (10h)** — DAG mới, bootstrap Job, images, resources, deployment profiles.
- [ ] **R6 — Observability & Maintenance (8h)** — Metrics, logs, compaction, snapshot retention, backup/restore.
- [ ] **R7 — Benchmark & Cutover (12h)** — Load tests, oracle comparison, migration, rollback và tài liệu nghiệm thu.

- Tổng kế hoạch cơ sở: **94 giờ**
- Khối lượng chưa đánh dấu: **94 giờ**

Ước lượng thao tác phát triển sơ bộ, chưa gồm toàn bộ thời gian học Java/Iceberg, lỗi môi trường và các lần benchmark kéo dài.

Điểm khác biệt lớn nhất so với REARCHITECTURE_PLAN hiện tại là tôi đưa việc chứng minh incremental processing lên sớm hơn việc tạo toàn bộ nguồn 10 triệu event.

Bạn có thể chứng minh các thuật toán và recovery semantics bằng một fixture nhỏ, sau đó mới đưa dữ liệu lớn vào.

## Acceptance Gate

| Phase | Chỉ được chuyển bước khi |
|---|---|
| R0 | V1 có benchmark tái lập được |
| R1 | Java xử lý đúng tiny v1, Trino đọc được Iceberg |
| R2 | Late refund và incremental khớp full rebuild |
| R3 | Snapshot đủ khóa và hợp đồng v2 |
| R4 | Restart, gap và retry không mất/nhân đôi dữ liệu |
| R5 | Pipeline chạy hoàn chỉnh trên Kubernetes |
| R6 | Có thể phát hiện lỗi và phục hồi dữ liệu |
| R7 | Oracle khớp, benchmark đạt ngưỡng, rollback được |

# 22. Kế hoạch Migration từ v1 sang v2

Không overwrite dữ liệu và code v1 đang có. Hãy giữ một Git tag hoặc release baseline.

```mermaid
flowchart TD
    V1[ShopLake v1: Python · Full-scan transformation · Baseline]
    S[V1/V2 compatible source: Cùng fixture, cùng dữ liệu, cùng expected]
    R[V1 pipeline: Reference]
    C[V2 pipeline: Candidate]
    O[Compare with independent oracle]
    P[PASS: Chuyển consumer sang v2]
    F[FAIL: Giữ v1, điều tra v2]
    V1 --> S
    S --> R
    S --> C
    R --> O
    C --> O
    O --> P
    O --> F
```

V1 và v2 sử dụng namespace, prefix, checkpoint và report pointer riêng. Có thể chạy shadow comparison tuần tự trên laptop hoặc song song ở môi trường đủ tài nguyên, nhưng phải tôn trọng khóa writer.

Khi chuyển sang dataset mới có Customer và 10.000 Product, không so tổng doanh số v2 với tổng doanh số bộ v1 khác dữ liệu. So sánh với Oracle tại cùng source checkpoint.

Đồng thời cần phân biệt rollback báo cáo với rollback dữ liệu nguồn: trỏ dashboard về v1 chỉ giúp người dùng xem báo cáo v1 cũ. Điều đó không có nghĩa v1 đã xử lý được những sự kiện mới phát sinh từ v2.

# 23. Tổng kết: kiến trúc tôi sẽ chốt cho ShopLake

| Hạng mục | Quyết định |
|---|---|
| Java Generator | **Xây lại** |
| Java Producer | **Xây mới** |
| Java Ingestion | **Xây lại** |
| Data Contract | **Thiết kế lại** |
| Raw Zone | Giữ, bổ sung lineage và retention |
| Bronze Zone | Giữ bảng events, cải tiến schema và commit grouping |
| Silver Zone | **Chuyển sang incremental MERGE** |
| Gold Zone | **Chuyển sang affected-group processing** |
| SeaweedFS | Giữ |
| Iceberg | Giữ, tối ưu file và partition |
| Lakekeeper | Giữ |
| Trino | Giữ |
| dbt | Giữ, refactor toàn bộ model cần thiết |
| PostgreSQL | Mở rộng control plane |
| Airflow | Refactor DAG |
| Kubernetes | Giữ k3d, cải tiến deployment |
| Python Oracle | Giữ và mở rộng |
| Streamlit | Giữ trước mắt |
| Spring Boot/React | Hoãn |
| Kafka/Debezium | Mở rộng sau |
| Spark/Flink | Không đưa vào v2.0 |

## Kiến trúc trước và sau khi rearchitect

| | ShopLake v1 | ShopLake v2 |
|---|---|---|
| Processing | Batch | Incremental micro-batch |
| Ingestion language | Python | Java |
| Source | Finite JSONL | Snapshot + CDC + continuous feed |
| Bronze | Batch append | Commit group append |
| Silver | Full-history MERGE | Delta + version-aware MERGE |
| Gold | Full rebuild | Affected-group recomputation |
| Progress tracking | Batch/run | Checkpoint + source position |
| Fault recovery | Batch reconciliation | Stage recovery + commit reconciliation |
| Data quality | Full validation | Incremental quality + periodic full audit |
| Observability | Logs và audit | Metrics + logs + lineage |
| Infrastructure | Local Kubernetes lab | Resource-aware Kubernetes deployment |
| Production readiness | MVP đã được nghiệm thu | Production-oriented, cần kiểm chứng |

**Thứ tự ưu tiên cuối cùng của tôi là: tính đúng → incremental processing → Java ingestion → nguồn liên tục → hiệu năng → vận hành → mở rộng công nghệ.**

Thành công lớn nhất của lần tái kiến trúc không phải là chuyển được bao nhiêu dòng Python sang Java, mà là chứng minh được rằng:

> Trên một lakehouse chứa hơn 10 triệu sự kiện, khi một khoản hoàn tiền đến muộn, ShopLake có thể xác định đúng dữ liệu bị ảnh hưởng, chỉ xử lý phần cần thiết, công bố báo cáo nhất quán và cho kết quả không đổi khi retry hoặc replay.

Nếu đạt được điều đó, cộng với benchmark, fault injection, backup/restore và Kubernetes deployment có bằng chứng, ShopLake sẽ trở thành một dự án Data Engineering có chiều sâu kỹ thuật đáng kể, thay vì chỉ là một bản demo tích hợp nhiều công nghệ.
