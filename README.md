# NYC Taxi Data Lakehouse on Google Cloud

An end-to-end data engineering project integrating historical NYC taxi trip data and near-real-time change events into a cloud-based analytical warehouse. The solution combines batch ingestion, streaming ingestion, data quality validation, dimensional modeling, and analytics-ready datasets.

> **Project status:** Academic team project. This repository documents the original Google Cloud implementation. The cloud environment is not currently active; the architecture and source code are retained for review and reproducibility.

## Table of contents

- [Business context](#business-context)
- [Architecture](#architecture)
- [Technology stack](#technology-stack)
- [Data sources](#data-sources)
- [Batch processing](#batch-processing)
- [Streaming processing](#streaming-processing)
- [Data quality](#data-quality)
- [Data warehouse and analytics](#data-warehouse-and-analytics)
- [Repository structure](#repository-structure)
- [Getting started](#getting-started)
- [Limitations and future improvements](#limitations-and-future-improvements)

## Business context

Taxi trip records describe urban mobility, but raw monthly files and incoming trip events are not directly suitable for operational reporting. This project addresses the challenge of integrating heterogeneous data, processing historical and incoming records, and providing a consistent analytical model for transportation analysis.

**Analytical questions:**

- How do trip demand and revenue change over time?
- Which pickup and drop-off zones have the highest trip volumes?
- How does demand vary by hour and day of week?
- How does weather relate to weekly taxi demand?
- How can historical records and incoming trip events be combined for reporting while retaining data quality controls?

## Architecture

```mermaid
flowchart TD
    A[NYC TLC monthly Parquet] --> D[Dataproc PySpark ingestion]
    B[Weather API] --> D
    C[Holiday API] --> D
    D --> E[GCS Bronze]
    E --> F[Dataproc transformation]
    L[Taxi zone lookup] --> F
    F --> G[GCS Silver]
    G --> H[BigQuery historical staging]
    I[CDC Avro files in GCS] --> J[Cloud Run publisher]
    J --> K[Pub/Sub file notifications]
    K --> M[Dataflow / Apache Beam]
    I --> M
    M --> N[BigQuery real-time staging]
    M --> O[BigQuery error table]
    H --> P[Great Expectations validation]
    P --> Q[dbt staging and unified trips]
    N --> Q
    Q --> R[Dimensional warehouse]
    R --> S[Analytical aggregates]
    S --> T[Dashboard / BI]
    U[Airflow orchestration] -.-> D
    U -.-> P
    U -.-> Q
```

The batch and streaming paths converge in BigQuery and dbt. The streaming path processes file-based CDC notifications rather than querying the historical TLC data source continuously.

## Technology stack

| Layer | Technology | Purpose |
|---|---|---|
| Storage | Google Cloud Storage | Raw and standardized Parquet data; streaming Avro files |
| Batch compute | Dataproc, PySpark | Extraction, data cleaning, transformation and staging load |
| Orchestration | Apache Airflow | Dependency management and scheduling of batch jobs |
| Event ingestion | Cloud Run, Pub/Sub | Publish file-event metadata and decouple producers from consumers |
| Stream processing | Dataflow, Apache Beam | Read Avro records, parse and validate events, route outputs |
| Data quality | Great Expectations, dbt tests | Validate staging and analytical models |
| Warehouse | BigQuery | Historical and real-time staging, dimensions, facts and aggregates |
| Transformation | dbt, SQL | Unified data model and analytical tables |
| Deployment | Docker, Cloud Run jobs | Containerized dbt and quality validation workloads |
| Visualization | BI/dashboard layer | Present mobility and revenue metrics |

## Data sources

| Source | Data | Role |
|---|---|---|
| [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) | Yellow and green taxi records, monthly Parquet files | Historical trip fact data |
| [Open-Meteo](https://open-meteo.com/) | Historical weather observations | Weather-related analysis |
| Public holiday API | Holiday dates | Calendar context |
| TLC taxi zone lookup | Location identifiers and zone attributes | Geographic dimension |
| CDC Avro sample / file events | Incoming trip changes | Streaming ingestion and validation |

## Batch processing

The historical pipeline implements a layered approach from raw files to analytical tables.

### 1. Ingestion — Bronze

[01_ingest_to_bronze.py](batch_project/spark_jobs/01_ingest_to_bronze.py) retrieves monthly yellow and green taxi data, weather observations and holiday data, then stores raw inputs in Cloud Storage. The Bronze layer separates source extraction from downstream transformations.

### 2. Transformation — Silver

[02_bronze_to_silver.py](batch_project/spark_jobs/02_bronze_to_silver.py) processes the raw datasets using PySpark, standardizes trip schemas across taxi types, enriches records using lookup data, and prepares weather and holiday datasets. Standardized outputs are written to Cloud Storage in Parquet format.

### 3. Warehouse loading — Staging

[03_silver_to_staging.py](batch_project/spark_jobs/03_silver_to_staging.py) loads standardized data into BigQuery staging tables. The implementation includes validation and period-based loading logic. JSON schemas are maintained in [batch_project/schema](batch_project/schema).

### 4. Orchestration

The [Airflow batch DAG](batch_project/dags/batch_pipeline_dag.py) coordinates source availability, Dataproc processing, the Great Expectations Cloud Run job, and dbt run/test jobs. [Airflow monitoring](batch_project/dags/airflow_monitoring.py) contains the monitoring implementation.

```mermaid
flowchart LR
    A[Check source] --> B[Bronze ingestion] --> C[Silver processing] --> D[BigQuery staging]
    D --> E[GX validation] --> F[dbt run] --> G[dbt test]
```

## Streaming processing

The streaming component demonstrates event-driven ingestion of trip changes using Avro files and Pub/Sub.

1. The [CDC publisher](streaming_project/cdc_publisher/app.py), deployed as a Cloud Run service, publishes file metadata to Pub/Sub.
2. [stream_pipeline.py](streaming_project/dataflow/stream_pipeline.py) consumes these messages using Apache Beam on Dataflow.
3. The pipeline reads the referenced Avro files from Cloud Storage, parses trip records and applies validation.
4. Valid records are routed to the BigQuery real-time staging table; invalid records are sent to an error table for troubleshooting.
5. dbt unifies real-time and historical staging data for downstream analysis.

The implementation includes scripts for creating tables, deploying and cancelling the Dataflow job, inspecting Avro, and querying accepted and rejected records.

**Testing:** [Local parser test](streaming_project/dataflow/test_local_parser.py) and [Beam transform test](streaming_project/dataflow/test_beam_transforms.py) can be used to verify parsing and error routing. Historical test outputs are retained in [streaming_project/evidence](streaming_project/evidence). These are development evidence, not a claim of current cloud uptime or throughput.

## Data quality

| Control | Implementation |
|---|---|
| Warehouse schema | JSON schema files and BigQuery staging definitions |
| Batch expectations | Great Expectations suite and staging checkpoint |
| Streaming validation | Beam parsing, validation, and error routing |
| Model testing | dbt schema tests on dimensional and fact models |
| Operational inspection | SQL checks for real-time trips and errors |

See [Great Expectations configuration](batch_project/gx), [dbt schema tests](dbt/models/mart/schema.yml), and [streaming checks](streaming_project/dataflow).

## Data warehouse and analytics

### Dimensional model

The dbt project separates source standardization, the unified trip model, dimensional marts and reporting aggregates.

| Model | Purpose |
|---|---|
| stg_taxi_trips | Historical trips |
| stg_realtime_taxi_trips | Incoming trip records |
| stg_taxi_lookup | Taxi zone reference data |
| int_taxi_trips_unified | Unified historical and real-time records |
| fact_taxi_trips | Central trip fact model |
| dim_location | Pickup/drop-off location context |
| dim_time | Time context |
| dim_vendor | Taxi vendor context |
| dim_service_type | Taxi service category |
| dim_payment | Payment method |
| dim_rate_code | Rate code context |
| dim_weather | Weather context |
| dim_holiday | Holiday context |

### Analytics-ready models

| Aggregate model | Reporting use case |
|---|---|
| agg_pickup_zone_map | Spatial pickup demand |
| agg_dropoff_zone_map | Spatial drop-off demand |
| agg_revenue_by_date | Revenue trends |
| agg_trips_by_day_of_week | Weekly demand patterns |
| agg_trips_by_zone_hour | Location and hourly demand |
| agg_weather_impact_weekly | Weekly weather and trip patterns |

These models are designed to support dashboard views of revenue, trip counts, geographic distribution, temporal patterns and weather-related trends. The dashboard itself is not included in the source repository, and the cloud reporting environment is not currently available for verification.

## Repository structure

```text
nyc-taxi-data-lakehouse/
├── batch_project/
│   ├── dags/             # Airflow workflow and monitoring
│   ├── deployment/       # Cloud Run job definitions
│   ├── gx/               # Great Expectations configuration
│   ├── reference/        # Taxi zone lookup
│   ├── schema/           # BigQuery schemas
│   ├── scripts/          # Quality setup and execution
│   └── spark_jobs/        # Bronze, Silver and staging jobs
├── dbt/
│   ├── macros/
│   ├── models/
│   │   ├── staging/      # Standardization and integration
│   │   ├── mart/         # Fact and dimensions
│   │   ├── aggregate/    # Reporting tables
│   │   └── smoke/        # Smoke model
│   ├── seeds/
│   └── Dockerfile
├── streaming_project/
│   ├── cdc_publisher/    # Cloud Run event publisher
│   ├── dataflow/         # Beam pipeline, tests and SQL checks
│   ├── deployment/       # Service definition
│   └── evidence/         # Historical development test logs
└── README.md
```

## Getting started

### Review and local testing

```bash
git clone https://github.com/htram256/nyc-taxi-data-lakehouse.git
cd nyc-taxi-data-lakehouse/streaming_project/dataflow
python -m venv .venv
# Activate the virtual environment for your operating system
python -m pip install -r requirements.txt
python test_local_parser.py
python test_beam_transforms.py
```

Run these in a compatible Python environment with the included Avro sample. Local test execution does not require launching the full Google Cloud architecture; review dependencies and test inputs first.

### Recreating the original cloud environment

A complete cloud deployment requires a billing-enabled Google Cloud project, suitable IAM permissions and service accounts, Cloud Storage buckets, BigQuery datasets, Pub/Sub, container images, Cloud Run jobs and services, Dataproc, Dataflow, and an Airflow environment.

1. Review and configure the project-specific names, regions, datasets, and bucket paths in the source and deployment files.
2. Provision the required resources and upload the Spark jobs, schemas and reference data.
3. Configure the dbt BigQuery profile and deploy the Cloud Run job definitions.
4. Deploy the Airflow DAG and execute the historical batch pipeline.
5. Create the real-time tables before configuring the CDC publisher and Dataflow job.
6. Review the preflight script and deployment scripts before launching any billable resources.
7. Verify staging records, rejected events, dbt tests and reporting tables; stop streaming resources when no longer needed.

This is a deployment guide, not a one-command installer. The original project-specific configuration must be adapted to a new GCP environment. Do not commit credentials or service-account keys.

## Limitations and future improvements

- The current repository is a historical academic implementation, not an active production service.
- The CDC path is file-event based; a live database CDC connector is not demonstrated here.
- Future work includes parameterized deployment, infrastructure as code, automated CI testing, monitoring and alerting, cost controls, and stronger replay/idempotency guarantees.
- A local-first version could make the demonstration reproducible without relying on paid cloud resources.

## References

- [NYC Taxi & Limousine Commission](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
- [Google Cloud documentation](https://cloud.google.com/docs)
- [Apache Beam](https://beam.apache.org/)
- [Apache Airflow](https://airflow.apache.org/)
- [dbt documentation](https://docs.getdbt.com/)
- [Great Expectations](https://docs.greatexpectations.io/)
