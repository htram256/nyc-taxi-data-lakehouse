# 🚕 NYC Taxi Data Lakehouse | Google Cloud Platform

<p align="center">
  <img alt="Google Cloud" src="https://img.shields.io/badge/Google_Cloud-4285F4?style=for-the-badge&logo=googlecloud&logoColor=white" />
  <img alt="Python" src="https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white" />
  <img alt="Apache Spark" src="https://img.shields.io/badge/Apache_Spark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white" />
  <img alt="Airflow" src="https://img.shields.io/badge/Apache_Airflow-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white" />
  <img alt="BigQuery" src="https://img.shields.io/badge/BigQuery-669DF6?style=for-the-badge&logo=googlebigquery&logoColor=white" />
  <img alt="Apache Beam" src="https://img.shields.io/badge/Apache_Beam-F58220?style=for-the-badge&logo=apachebeam&logoColor=white" />
  <img alt="dbt" src="https://img.shields.io/badge/dbt-FF694B?style=for-the-badge&logo=dbt&logoColor=white" />
  <img alt="Docker" src="https://img.shields.io/badge/Docker-2496ED?style=for-the-badge&logo=docker&logoColor=white" />
</p>

> **Dự án Data Engineering end-to-end:** Xây dựng hệ thống tích hợp dữ liệu taxi New York từ nhiều nguồn, kết hợp xử lý theo lô (Batch) và xử lý sự kiện gần thời gian thực (Streaming), kiểm soát chất lượng dữ liệu, xây dựng Data Warehouse và phục vụ phân tích giao thông đô thị.

![Project](https://img.shields.io/badge/Project-Academic_Team-8250DF) ![Architecture](https://img.shields.io/badge/Architecture-Batch_%2B_Streaming-2EA44F) ![Status](https://img.shields.io/badge/Cloud-Archived-orange)

---

## 📑 Mục lục

- [1. Tổng quan bài toán](#1-tổng-quan-bài-toán)
- [2. Kiến trúc hệ thống](#2-kiến-trúc-hệ-thống)
- [3. Công nghệ sử dụng](#3-công-nghệ-sử-dụng)
- [4. Nguồn dữ liệu](#4-nguồn-dữ-liệu)
- [5. Batch Data Pipeline](#5-batch-data-pipeline)
- [6. Streaming Data Pipeline](#6-streaming-data-pipeline)
- [7. Data Quality và kiểm thử](#7-data-quality-và-kiểm-thử)
- [8. Data Warehouse và dbt](#8-data-warehouse-và-dbt)
- [9. Dashboard và phân tích](#9-dashboard-và-phân-tích)
- [10. Cấu trúc repository](#10-cấu-trúc-repository)
- [11. Hướng dẫn triển khai](#11-hướng-dẫn-triển-khai)
- [12. Hạn chế và hướng phát triển](#12-hạn-chế-và-hướng-phát-triển)

---

## 1. Tổng quan bài toán

### 🎯 Bối cảnh

Dữ liệu chuyến taxi NYC TLC được công bố dưới dạng file theo từng tháng. Dữ liệu có nhiều loại dịch vụ taxi, cấu trúc khác nhau và cần bổ sung thông tin khu vực, thời tiết, ngày lễ để phân tích. Một hệ thống chỉ sử dụng file rời hoặc truy vấn trực tiếp dữ liệu thô sẽ khó duy trì khi dữ liệu tăng và cần tích hợp thêm sự kiện mới.

### 💡 Mục tiêu

- Tích hợp dữ liệu từ file Parquet, CSV, API và dữ liệu sự kiện Avro.
- Tách tầng Bronze (dữ liệu thô), Silver (dữ liệu chuẩn hóa) và tầng phục vụ phân tích trên BigQuery.
- Tự động hóa các bước xử lý lịch sử bằng Apache Airflow.
- Tiếp nhận sự kiện thay đổi qua Pub/Sub và Apache Beam, tách bản ghi lỗi khỏi bản ghi hợp lệ.
- Kiểm tra chất lượng dữ liệu bằng Great Expectations và dbt.
- Xây dựng mô hình Fact - Dimension và các bảng tổng hợp phục vụ dashboard.

| Bài toán phân tích | Giá trị sử dụng |
|---|---|
| Nhu cầu taxi theo giờ, ngày trong tuần | Xác định thời điểm cao điểm |
| Phân bố điểm đón và trả khách | Nhận diện khu vực tập trung nhu cầu |
| Doanh thu theo thời gian | Theo dõi xu hướng hoạt động |
| Thời tiết và ngày lễ | Bổ sung bối cảnh khi đánh giá biến động nhu cầu |

## 2. Kiến trúc hệ thống

### 🏗️ Kiến trúc tổng thể

```mermaid
---
config:
  theme: neutral
  flowchart:
    htmlLabels: false
    padding: 20
---
flowchart TD
    subgraph BATCH[Batch Processing]
      A[NYC TLC Parquet] --> D[Dataproc / PySpark]
      B[Weather API] --> D
      C[Nager.Date API] --> D
      D --> E[(GCS Bronze)]
      E --> F[Chuẩn hóa dữ liệu]
      L[Taxi Zone CSV] --> F
      F --> G[(GCS Silver)]
      G --> H[(BigQuery Batch Staging)]
      H --> P[Great Expectations]
    end
    subgraph STREAM[Streaming Processing]
      SQL[🐘 Cloud SQL PostgreSQL] --> DS[🔁 Datastream]
      DS --> I[(📁 GCS CDC Avro)]
      I --> EV[⚡ Eventarc]
      EV --> J[☁️ Cloud Run Publisher]
      J --> K[Pub/Sub]
      K --> M[Dataflow / Apache Beam]
      I --> M
      M --> N[(BigQuery Realtime Staging)]
      M --> O[(Error Table)]
    end
    subgraph ANALYTICS[Data Warehouse and Analytics]
      P --> Q[dbt Unified Trips]
      N --> Q
      Q --> R[Fact and Dimensions]
      R --> S[Aggregation Models]
      S --> T[Looker Studio]
    end
    U[Apache Airflow] -.-> D
    U -.-> P
    U -.-> Q
    classDef batch fill:#e4f2f8,stroke:#334155,color:#172554
    classDef stream fill:#fff1df,stroke:#70513a,color:#431407
    classDef warehouse fill:#e6f5ea,stroke:#456453,color:#14532d
    classDef err fill:#fee2e2,stroke:#dc2626,color:#7f1d1d
    classDef control fill:#f0e8fa,stroke:#6e577f,color:#581c87
    class A,B,C,D,E,F,G,H,L batch
    class SQL,DS,I,EV,J,K,M,N stream
    class Q,R,S,T warehouse
    class O err
    class U,P control
```

| Màu trong sơ đồ | Thành phần |
|---|---|
| 🔵 Xanh dương | Batch ingestion và ETL |
| 🟠 Cam | Streaming và event-driven processing |
| 🟣 Tím | Điều phối và kiểm tra chất lượng |
| 🟢 Xanh lá | Data Warehouse và Analytics |
| 🔴 Đỏ | Luồng xử lý bản ghi lỗi |

Hai pipeline hội tụ tại BigQuery. Airflow điều phối luồng batch; Pub/Sub và Dataflow tiếp nhận các sự kiện file Avro. dbt chuẩn hóa và hợp nhất hai nguồn để xây dựng các mô hình phục vụ phân tích.

## 3. Công nghệ sử dụng

| Công nghệ | Nhiệm vụ trong dự án |
|---|---|
| ☁️ Google Cloud Storage | Lưu dữ liệu thô, dữ liệu chuẩn hóa và file Avro |
| ⚡ Dataproc / PySpark | Xử lý phân tán, chuẩn hóa và nạp dữ liệu theo lô |
| 🔄 Cloud Composer / Apache Airflow | Điều phối DAG, quản lý phụ thuộc giữa các task |
| 📩 Pub/Sub | Truyền thông điệp chứa metadata file sự kiện |
| 🐳 Docker | Đóng gói dbt và CDC Publisher để triển khai Cloud Run; không dùng Docker Compose |
| 📦 Artifact Registry | Lưu container image phục vụ triển khai |
| 🐘 Cloud SQL PostgreSQL | Nguồn giao dịch mô phỏng cho CDC |
| 🔁 Datastream | Thu nhận thay đổi từ PostgreSQL thành Avro trên GCS |
| ⚡ Eventarc | Kích hoạt Publisher khi file CDC xuất hiện |
| 🚀 Cloud Run | Chạy CDC publisher, dbt và job kiểm thử GX |
| 🌊 Dataflow / Apache Beam | Đọc Avro, xử lý streaming, kiểm tra và phân luồng dữ liệu |
| 🗄️ BigQuery | Data Warehouse, staging, mart và aggregate |
| 🧱 dbt / SQL | Chuẩn hóa dữ liệu, mô hình hóa, kiểm thử |
| ✅ Great Expectations | Kiểm soát chất lượng dữ liệu staging |
| 📊 Looker Studio | Trực quan hóa chỉ số giao thông |

## 4. Nguồn dữ liệu

| Nguồn | Định dạng | Nội dung | Mục đích |
|---|---|---|---|
| [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) | Parquet | Yellow Taxi, Green Taxi | Dữ liệu lịch sử chuyến đi |
| [Open-Meteo](https://open-meteo.com/) | API/JSON | Dữ liệu thời tiết theo giờ | Phân tích theo điều kiện thời tiết |
| [Nager.Date API](https://date.nager.at/) | API/JSON | Ngày lễ tại Hoa Kỳ | Bổ sung yếu tố lịch |
| [Taxi Zone Lookup](batch_project/reference/taxi_lookup.csv) | CSV | LocationID, Borough, Zone, Service Zone | Chuẩn hóa địa điểm |
| [CDC sample](streaming_project/dataflow/sample_cdc.avro) | Avro | Bản ghi sự kiện mẫu | Kiểm thử streaming |

### 📋 Nhóm thuộc tính nghiệp vụ

- **Thời gian:** thời điểm đón khách, trả khách.
- **Địa điểm:** mã zone đón/trả khách, thuộc tính khu vực từ lookup.
- **Chuyến đi:** khoảng cách, số hành khách, loại dịch vụ.
- **Thanh toán:** loại thanh toán, giá cước và các khoản liên quan.
- **Bối cảnh:** thời tiết, ngày lễ.

Các nguồn lịch sử và streaming cần được đưa về cấu trúc thống nhất trước khi tổng hợp chỉ số. Xem định nghĩa nguồn trong [sources.yml](dbt/models/staging/sources.yml) và [schema JSON](batch_project/schema).

## 5. Batch Data Pipeline

### 🥉 Bước 1 — Ingestion vào Bronze Layer

**Source:** [01_ingest_to_bronze.py](batch_project/spark_jobs/01_ingest_to_bronze.py)

- Tải dữ liệu Yellow và Green Taxi theo kỳ tháng từ NYC TLC.
- Thu thập thông tin thời tiết và ngày lễ từ API.
- Lưu dữ liệu đầu vào trên Google Cloud Storage để tách biệt bước thu thập với xử lý downstream.
- Khi một bước chuyển đổi gặp lỗi, dữ liệu raw là nguồn để kiểm tra lại và chạy lại quy trình.

**Đầu vào:** file Parquet và phản hồi API. **Đầu ra:** dữ liệu Bronze trên GCS.

### 🥈 Bước 2 — Transformation vào Silver Layer

**Source:** [02_bronze_to_silver.py](batch_project/spark_jobs/02_bronze_to_silver.py)

- Đọc dữ liệu từ Bronze bằng PySpark.
- Chuẩn hóa cấu trúc Yellow Taxi và Green Taxi để sử dụng chung trong hệ thống phân tích.
- Đưa kiểu dữ liệu và tên thuộc tính về cấu trúc phù hợp với tầng downstream.
- Sử dụng taxi lookup để bổ sung ngữ cảnh địa điểm; chuẩn bị dữ liệu thời tiết và ngày lễ.
- Ghi dữ liệu đã chuẩn hóa dưới dạng Parquet vào Silver Layer.

**Đầu vào:** Bronze và lookup. **Đầu ra:** các bộ dữ liệu Silver.

### 🥇 Bước 3 — Load vào BigQuery Staging

**Source:** [03_silver_to_staging.py](batch_project/spark_jobs/03_silver_to_staging.py)

- Đọc dữ liệu Silver.
- Áp dụng schema và logic kiểm tra trước khi ghi.
- Nạp dữ liệu theo kỳ xử lý vào BigQuery staging.
- Tạo đầu vào cho các bước kiểm tra chất lượng và mô hình hóa downstream.

**Đầu vào:** Silver Parquet. **Đầu ra:** bảng staging BigQuery.

### 🔄 Bước 4 — Orchestration bằng Cloud Composer / Apache Airflow

**Source:** [batch_pipeline_dag.py](batch_project/dags/batch_pipeline_dag.py)

```mermaid
---
config:
  theme: neutral
  flowchart:
    htmlLabels: false
    padding: 20
---
flowchart TD
    A[Kiểm tra dữ liệu TLC] --> B[Dataproc: Ingest Bronze]
    B --> C[Dataproc: Transform Silver]
    C --> D[Dataproc: Load Staging]
    D --> E[Cloud Run: GX validation]
    E --> F[Cloud Run: dbt run]
    F --> G[Cloud Run: dbt test]
    classDef ingest fill:#e4f2f8,stroke:#334155,color:#172554
    classDef test fill:#f0e8fa,stroke:#6e577f,color:#581c87
    classDef model fill:#e6f5ea,stroke:#456453,color:#14532d
    class A,B,C,D ingest
    class E,G test
    class F model
```

| Thành phần DAG | Chức năng |
|---|---|
| Kiểm tra nguồn | Chờ dữ liệu TLC sẵn sàng |
| DataprocCreateBatchOperator | Tạo các batch PySpark cho Bronze, Silver và staging |
| CloudRunExecuteJobOperator | Kích hoạt job kiểm thử và mô hình hóa |
| dbt run | Xây dựng bảng phân tích |
| dbt test | Kiểm tra mô hình sau khi xây dựng |

Các task có quan hệ phụ thuộc để bước downstream chỉ tiếp tục khi bước upstream đáp ứng điều kiện thực thi. Theo dõi workflow tại [airflow_monitoring.py](batch_project/dags/airflow_monitoring.py).

## 6. Streaming Data Pipeline

### 🌊 Luồng xử lý sự kiện

```mermaid
---
config:
  theme: neutral
  flowchart:
    htmlLabels: false
    padding: 20
---
flowchart LR
    SQL[🐘 PostgreSQL] --> DS[🔁 Datastream]
    DS --> A[(📁 Avro / GCS)]
    A --> EV[⚡ Eventarc]
    EV --> B[☁️ Cloud Run]
    B --> C[Pub/Sub]
    C --> D[Beam / Dataflow]
    A --> D
    D --> E{Validation}
    E -->|Hợp lệ| F[(Realtime Staging)]
    E -->|Không hợp lệ| G[(Error Table)]
    classDef source fill:#fff1df,stroke:#70513a,color:#431407
    classDef good fill:#e6f5ea,stroke:#456453,color:#14532d
    classDef bad fill:#fee2e2,stroke:#dc2626,color:#7f1d1d
    class SQL,DS,A,EV,B,C,D,E source
    class F good
    class G bad
```

### 6.0. Nguồn CDC và kiến trúc triển khai gốc

Trong triển khai gốc, nhóm mô phỏng giao dịch taxi trên Cloud SQL PostgreSQL, dùng Datastream để thu nhận thay đổi và lưu Avro vào GCS. Eventarc kích hoạt Cloud Run Publisher, sau đó Pub/Sub chuyển metadata đến Dataflow. Repository hiện lưu phần publisher, Beam và các mẫu Avro; không bao gồm toàn bộ cấu hình hạ tầng nguồn.

### 6.1. CDC Publisher

**File:** [app.py](streaming_project/cdc_publisher/app.py)

Publisher được đóng gói bằng Dockerfile và triển khai dưới dạng Cloud Run service. Khi nhận thông tin về file CDC Avro trên GCS, publisher tạo thông điệp metadata gửi tới Pub/Sub. Việc truyền thông điệp thay vì truyền toàn bộ file giúp tách thành phần phát sự kiện khỏi thành phần xử lý dữ liệu.

### 6.2. Dataflow / Apache Beam

**File:** [stream_pipeline.py](streaming_project/dataflow/stream_pipeline.py)

1. Đọc sự kiện metadata từ Pub/Sub.
2. Xác định file Avro tương ứng trên Cloud Storage.
3. Đọc và parse các bản ghi CDC.
4. Chuẩn hóa dữ liệu theo cấu trúc đích và kiểm tra tính hợp lệ.
5. Ghi bản ghi hợp lệ vào bảng real-time staging trên BigQuery.
6. Đưa bản ghi lỗi sang bảng lỗi riêng để hỗ trợ rà soát và không trộn dữ liệu lỗi vào tập phân tích.

### 6.3. Tích hợp Batch và Streaming

**Cơ chế tích hợp:** hai staging model sử dụng cùng danh sách 9 thuộc tính để sinh surrogate key bằng dbt_utils: service_type, vendor_id, pickup_datetime, dropoff_datetime, pickup_location_id, dropoff_location_id, trip_distance, fare_amount và total_amount. Model unified dùng UNION ALL, giữ record_source, rồi dùng ROW_NUMBER theo trip_id để ưu tiên Batch và bản ghi Realtime mới nhất. Fact sử dụng incremental MERGE theo trip_id, partition theo tháng và clustering theo khu vực/loại dịch vụ; lookback mặc định 120 ngày.

**Giới hạn:** cùng danh sách thuộc tính không tự bảo đảm khóa giống nhau nếu kiểu dữ liệu hoặc cách chuẩn hóa khác nhau. Cần kiểm thử các trường hợp trùng giữa nguồn, cập nhật đến muộn và chạy lại pipeline.

| Batch | Streaming |
|---|---|
| Dữ liệu TLC theo tháng | Sự kiện file CDC Avro |
| Điều phối bằng Airflow | Kích hoạt theo thông điệp Pub/Sub |
| PySpark trên Dataproc | Apache Beam trên Dataflow |
| Historical staging | Real-time staging và error table |

Hai nguồn được chuẩn hóa trong các model staging dbt, sau đó hợp nhất qua [int_taxi_trips_unified.sql](dbt/models/staging/int_taxi_trips_unified.sql). Nguồn CDC trong triển khai gốc là PostgreSQL qua Datastream; mã nguồn lưu trong repository tập trung vào phần xử lý file sự kiện phía downstream.

## 7. Data Quality và kiểm thử

### 🛡️ Kiểm soát chất lượng theo tầng

| Tầng | Phương pháp | File minh chứng |
|---|---|---|
| Batch staging | JSON schema | [schema](batch_project/schema) |
| Batch validation | Expectation suite, checkpoint | [gx](batch_project/gx) |
| Streaming | Parse và kiểm tra dữ liệu, tách bản ghi lỗi | [stream_pipeline.py](streaming_project/dataflow/stream_pipeline.py) |
| Data Mart | Kiểm thử schema và quan hệ mô hình | [schema.yml](dbt/models/mart/schema.yml) |
| Giám sát | Truy vấn dữ liệu hợp lệ và lỗi | [dataflow](streaming_project/dataflow) |

### 🔍 Nhóm kiểm tra Great Expectations

Các nhóm quy tắc chất lượng được thiết kế gồm:

| Nhóm | Nội dung kiểm tra |
|---|---|
| 🧱 Cấu trúc | Sự tồn tại của cột, kiểu dữ liệu |
| 🔢 Giá trị | Null, miền giá trị cho phép, khoảng hợp lệ |
| 📈 Phân phối | Phân phối giá trị, dấu hiệu bất thường |
| 🕒 Thời gian | Định dạng ngày giờ và khoảng thời gian hợp lệ |
| 🔗 Liên kết | Khóa ngoại và tính toàn vẹn dữ liệu |

Trong DAG hiện có, GX chạy **sau khi nạp BigQuery Staging và trước dbt run**. Các nhóm trên mô tả phạm vi thiết kế trong báo cáo; chi tiết quy tắc thực thi xem tại [GX configuration](batch_project/gx).

### 🧪 Kiểm thử Streaming

| Bài kiểm thử | Mục đích | Minh chứng |
|---|---|---|
| Local parser | Kiểm tra đọc và phân tích Avro, phát hiện dữ liệu không hợp lệ | [test_local_parser.py](streaming_project/dataflow/test_local_parser.py) |
| Beam DirectRunner | Kiểm tra transform và phân luồng hợp lệ/lỗi | [test_beam_transforms.py](streaming_project/dataflow/test_beam_transforms.py) |
| Avro inspection | Kiểm tra cấu trúc file mẫu | [inspect_avro.py](streaming_project/dataflow/inspect_avro.py) |
| BigQuery SQL checks | Kiểm tra dữ liệu đã tiếp nhận và bản ghi lỗi | [check_realtime_trips.sql](streaming_project/dataflow/check_realtime_trips.sql), [check_realtime_errors.sql](streaming_project/dataflow/check_realtime_errors.sql) |

📁 Các log phát triển được lưu tại [streaming_project/evidence](streaming_project/evidence), gồm kết quả kiểm thử parser và Beam DirectRunner. Đây là bằng chứng kiểm thử lịch sử, không phải kết quả chạy lại trong môi trường cloud hiện tại.

## 8. Data Warehouse và dbt

### 🧱 Các tầng mô hình

```mermaid
---
config:
  theme: neutral
  flowchart:
    htmlLabels: false
    padding: 20
---
flowchart TD
    A[Historical Staging] --> C[stg_taxi_trips]
    B[Realtime Staging] --> D[stg_realtime_taxi_trips]
    C --> E[int_taxi_trips_unified]
    D --> E
    E --> F[fact_taxi_trips]
    G[Dimensions] --> F
    F --> H[Aggregate Models]
    H --> I[Dashboard]
    classDef stg fill:#e4f2f8,stroke:#334155,color:#172554
    classDef mart fill:#f0e8fa,stroke:#6e577f,color:#581c87
    classDef gold fill:#e6f5ea,stroke:#456453,color:#14532d
    class A,B,C,D,E stg
    class F,G mart
    class H,I gold
```

| Layer | Model | Chức năng |
|---|---|---|
| Staging | [stg_taxi_trips](dbt/models/staging/stg_taxi_trips.sql) | Chuẩn hóa taxi lịch sử |
| Staging | [stg_realtime_taxi_trips](dbt/models/staging/stg_realtime_taxi_trips.sql) | Chuẩn hóa sự kiện streaming |
| Staging | [stg_taxi_lookup](dbt/models/staging/stg_taxi_lookup.sql) | Chuẩn hóa lookup địa điểm |
| Intermediate | [int_taxi_trips_unified](dbt/models/staging/int_taxi_trips_unified.sql) | Tích hợp hai luồng |
| Mart | [fact_taxi_trips](dbt/models/mart/fact_taxi_trips.sql) | Fact trung tâm phục vụ phân tích chuyến đi |
| Aggregate | [aggregate](dbt/models/aggregate) | Các bảng tổng hợp tối ưu cho báo cáo |

### ⭐ Mô hình Fact - Dimension

```mermaid
---
config:
  theme: neutral
  flowchart:
    htmlLabels: false
    padding: 20
---
flowchart TD
    L[dim_location] --- F[(fact_taxi_trips)]
    T[dim_time] --- F
    V[dim_vendor] --- F
    S[dim_service_type] --- F
    P[dim_payment] --- F
    R[dim_rate_code] --- F
    W[dim_weather] --- F
    H[dim_holiday] --- F
    classDef fact fill:#fff2ca,stroke:#735a21,color:#3c2b0b
    classDef dim fill:#dbeafe,stroke:#60a5fa,color:#172554
    class F fact
    class L,T,V,S,P,R,W,H dim
```

*Sơ đồ logic các chiều phân tích, không thay thế định nghĩa khóa và quan hệ vật lý trong SQL.*

| Dimension | Ý nghĩa |
|---|---|
| dim_location | Khu vực đón/trả khách |
| dim_time | Thời gian |
| dim_vendor | Nhà cung cấp dịch vụ taxi |
| dim_service_type | Loại hình dịch vụ |
| dim_payment | Phương thức thanh toán |
| dim_rate_code | Loại biểu giá |
| dim_weather | Bối cảnh thời tiết |
| dim_holiday | Bối cảnh ngày lễ |

Source: [dbt/models/mart](dbt/models/mart).

## 9. Dashboard và phân tích

### 📊 Reporting Layer — Looker Studio

| Bảng aggregate | Chỉ số / góc nhìn | Biểu đồ phù hợp |
|---|---|---|
| [agg_revenue_by_date](dbt/models/aggregate/agg_revenue_by_date.sql) | Xu hướng doanh thu theo ngày | Line chart |
| [agg_trips_by_day_of_week](dbt/models/aggregate/agg_trips_by_day_of_week.sql) | Phân bố chuyến đi theo ngày trong tuần | Bar chart |
| [agg_trips_by_zone_hour](dbt/models/aggregate/agg_trips_by_zone_hour.sql) | Nhu cầu theo vùng và giờ | Heatmap |
| [agg_pickup_zone_map](dbt/models/aggregate/agg_pickup_zone_map.sql) | Phân bố điểm đón khách | Map |
| [agg_dropoff_zone_map](dbt/models/aggregate/agg_dropoff_zone_map.sql) | Phân bố điểm trả khách | Map |
| [agg_weather_impact_weekly](dbt/models/aggregate/agg_weather_impact_weekly.sql) | Nhu cầu và thời tiết theo tuần | Time-series comparison |

### 🔎 Ví dụ câu hỏi phân tích

- Khung giờ nào có nhu cầu taxi cao tại từng vùng?
- Khu vực đón khách và khu vực trả khách có phân bố khác nhau như thế nào?
- Xu hướng doanh thu biến động ra sao theo ngày?
- Nhu cầu taxi biến động như thế nào trong các tuần có điều kiện thời tiết khác nhau?

Các bảng aggregate cung cấp dữ liệu sẵn sàng cho dashboard, giúp tách logic tính toán khỏi tầng trình bày. Kết quả ghi nhận trong đợt triển khai gốc: dữ liệu Batch và Realtime được hợp nhất tại fact_taxi_trips và trực quan hóa bằng Looker Studio. Các chỉ số tại thời điểm chụp:

| 📊 Chỉ số | Kết quả lịch sử |
|---|---:|
| Tổng chuyến đi | ~212,3 triệu |
| Chuyến đi Realtime | 503 |
| Giá cước trung bình | 12,80 USD |
| Khoảng cách trung bình | 1,87 dặm |

Dashboard có bộ lọc thời gian, thời tiết, nguồn dữ liệu; biểu đồ nhu cầu theo thời gian, bản đồ pickup/dropoff và bảng chuyến Realtime mới nhất. Trong đợt triển khai gốc, dbt-run và dbt-test hoàn thành thành công trong môi trường GCP gốc. Đây là kết quả lịch sử theo báo cáo, không phải kết quả chạy lại hiện tại; chưa đủ để xác nhận mọi trường hợp deduplication xuyên nguồn hoặc độ trễ cập nhật.

## 10. Cấu trúc repository

```text
nyc-taxi-data-lakehouse/
├── batch_project/
│   ├── dags/
│   │   ├── batch_pipeline_dag.py
│   │   └── airflow_monitoring.py
│   ├── deployment/cloud_run/
│   │   ├── gx-validation.yaml
│   │   ├── dbt-run.yaml
│   │   └── dbt-test.yaml
│   ├── gx/                      # Expectation suite và checkpoint
│   ├── reference/               # Taxi lookup CSV
│   ├── schema/                  # BigQuery schema
│   ├── scripts/
│   └── spark_jobs/
│       ├── 01_ingest_to_bronze.py
│       ├── 02_bronze_to_silver.py
│       └── 03_silver_to_staging.py
├── dbt/
│   ├── macros/
│   ├── models/
│   │   ├── staging/
│   │   ├── mart/
│   │   ├── aggregate/
│   │   └── smoke/
│   ├── seeds/
│   └── dbt_project.yml
├── streaming_project/
│   ├── cdc_publisher/
│   ├── dataflow/
│   │   ├── stream_pipeline.py
│   │   ├── sample_cdc.avro
│   │   ├── create_realtime_tables.sql
│   │   ├── deploy_dataflow.sh
│   │   ├── cancel_dataflow.sh
│   │   ├── preflight_no_cost.sh
│   │   ├── test_local_parser.py
│   │   └── test_beam_transforms.py
│   ├── deployment/
│   └── evidence/
└── README.md
```

## 11. Hướng dẫn triển khai

### 11.1. Clone repository và kiểm thử local

```bash
git clone https://github.com/htram256/nyc-taxi-data-lakehouse.git
cd nyc-taxi-data-lakehouse/streaming_project/dataflow
python -m venv .venv
```

Kích hoạt môi trường ảo phù hợp hệ điều hành, sau đó:

```bash
python -m pip install -r requirements.txt
python test_local_parser.py
python test_beam_transforms.py
```

Chọn phiên bản Python tương thích với dependencies. Hai bài test sử dụng dữ liệu mẫu và không cần khởi chạy toàn bộ hệ thống Google Cloud.

### 11.2. Chuẩn bị Google Cloud

Cần GCP project có billing, IAM/service account phù hợp, GCS, BigQuery, Pub/Sub, Dataproc, Dataflow, Cloud Run, container images và môi trường Airflow.

| Bước | Việc cần thực hiện |
|---|---|
| 1 | Cấu hình project ID, region, bucket, dataset và quyền trong các file triển khai |
| 2 | Tạo các bucket và dataset; tải Spark jobs, schema và lookup lên GCS |
| 3 | Cấu hình dbt profile, build image và triển khai các Cloud Run jobs trong [deployment/cloud_run](batch_project/deployment/cloud_run) |
| 4 | Đưa DAG vào Airflow và khởi chạy Batch Pipeline |
| 5 | Tạo bảng real-time bằng [create_realtime_tables.sql](streaming_project/dataflow/create_realtime_tables.sql) |
| 6 | Triển khai Cloud Run CDC publisher và Pub/Sub, kiểm tra cấu hình Dataflow |
| 7 | Xem [preflight_no_cost.sh](streaming_project/dataflow/preflight_no_cost.sh) và [deploy_dataflow.sh](streaming_project/dataflow/deploy_dataflow.sh) trước khi chạy tài nguyên tính phí |
| 8 | Kiểm tra staging, error table, dbt models và dashboard; dừng tài nguyên không sử dụng |

> ⚠️ Đây là hướng dẫn tái triển khai kiến trúc gốc, không phải installer tự động. Cần điều chỉnh cấu hình theo GCP project mới. Không commit service account key hoặc credentials.

## 12. Hạn chế và hướng phát triển

- Đây là dự án học tập nhóm; môi trường GCP gốc hiện không còn hoạt động. Source code, sơ đồ và log phát triển được lưu để tham khảo.
- Nguồn Streaming trong triển khai gốc sử dụng PostgreSQL và Datastream với dữ liệu chủ yếu mô phỏng. Cần kiểm thử thêm tính nhất quán khóa giữa hai nguồn và cập nhật tự động Gold Mart.
- Có thể cải tiến bằng cấu hình tham số hóa, Infrastructure as Code, CI/CD, cảnh báo monitoring, kiểm soát chi phí và cơ chế replay/idempotency chặt chẽ hơn.
- Có thể xây dựng phiên bản local-first để trình diễn pipeline mà không phụ thuộc tài nguyên cloud trả phí.

---

### 📚 Tài liệu tham khảo


- [Nager.Date](https://date.nager.at/) — dữ liệu ngày lễ.
- [Looker Studio](https://lookerstudio.google.com/) — nền tảng dashboard trong thiết kế dự án.

- [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
- [Google Cloud Documentation](https://cloud.google.com/docs)
- [Apache Spark](https://spark.apache.org/)
- [Apache Airflow](https://airflow.apache.org/)
- [Apache Beam](https://beam.apache.org/)
- [dbt Documentation](https://docs.getdbt.com/)
- [Great Expectations](https://docs.greatexpectations.io/)
