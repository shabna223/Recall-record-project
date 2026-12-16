# Automotive Recall Data Engineering & Analytics Platform — End-to-End Technical Project Report

**Reference Specification:** `Docs/data project_2_automotive.pdf`  
**Repository Root:** `Vehicle_recall/`  

---

## 1. Executive Summary

The **Automotive Recall Data Engineering & Analytics Platform** is an end-to-end data pipeline and analytics system built on vehicle recall data from the US National Highway Traffic Safety Administration (NHTSA). It implements a **Medallion Architecture (Bronze → Silver → Gold)** using containerized infrastructure (`Docker Compose`), simulated streaming (`Apache Kafka`), object storage (`MinIO`), an analytical SQL engine (`DuckDB` + `dbt`), workflow orchestration (`Prefect`), telemetry (`FastAPI` + `Prometheus` + `Grafana`), CI (`GitHub Actions`), and BI dashboards (`Streamlit`).

- **Problem Addressed:** NHTSA recall APIs are query-based rather than live event streams, and raw responses contain nested JSON arrays, inconsistent casing, mixed date formats, missing action numbers, empty-array booleans (`[]`), and duplicate campaign/vehicle rows. The platform ingests, streams, cleans, deduplicates, models, monitors, and visualizes these records reliably.
- **Current Implementation Status:** Core ingestion, Kafka streaming with DLQ, MinIO Bronze/Silver/Quarantine/Metrics storage, DuckDB persistence, dbt Gold models, Prefect orchestration, Prometheus/Grafana monitoring, Streamlit dashboards, and GitHub Actions CI are **implemented in code**. Runtime execution against live containers was **not executed** during this documentation review; additionally, several specific gaps against `Docs/data project_2_automotive.pdf` remain (detailed in Section 8).

---

## 2. Project Objectives and Scope

Per `Docs/data project_2_automotive.pdf`, the platform is designed to demonstrate the complete data engineering lifecycle and answer seven business questions:
1. Which manufacturers have the highest number of recalls?
2. Which vehicle models and model years are most affected?
3. Which components are frequently associated with recalls?
4. What are the most common safety defects?
5. How many vehicles are potentially affected?
6. How are recalls changing over time (monthly/yearly)?
7. Which manufacturers have recurring recall patterns?

**Scope Boundaries:**
- **Sample Input:** PostgreSQL table `vehicle_recall_records` holds the sample make/model/year records used to query the NHTSA `recallsByVehicle` API.
- **Simulated Streaming:** Kafka simulates streaming from API polling; it is not a live NHTSA event feed.

---

## 3. Technology Stack

| Technology | Purpose in the Project |
|---|---|
| **Python 3.12** | Core ingestion, async streaming, Silver cleaning, validation, and metrics services (`app/`, `monitoring/`, `orchestration/`). |
| **PostgreSQL 16** | Stores sample vehicle lookup records (`vehicle_recall_records` in `appdb`). |
| **Apache Kafka 4.1.1 & Kafka UI** | Message broker (`nhtsa.recalls.raw`) and Dead-Letter Topic (`nhtsa.recalls.dlq`) for simulated streaming. |
| **MinIO (`pgsty/silo`)** | S3-compatible data lake (`lakehouse` bucket) storing Bronze JSON, Silver Parquet, Quarantine JSON, and Quality Metrics JSON. |
| **pandas & PyArrow** | DataFrame standardization, type casting, deduplication, and typed Parquet serialization. |
| **DuckDB** | Analytical database (`./duckDB`) storing raw audit, Silver/Duplicate/Quarantine/Metrics tables, `pipeline_runs`, and Gold marts. |
| **dbt (`dbt-duckdb`)** | Builds Gold star-schema dimensions, fact table, aggregates, and schema/relationship tests (`dbt/`). |
| **Prefect** | Orchestrates end-to-end task dependencies, retries, and run status persistence (`orchestration/`). |
| **FastAPI, Prometheus & Grafana** | Exposes `/metrics` and `/status` (`monitoring/metrics_api.py`), scrapes telemetry, and renders `Recall Pipeline Health` (`monitoring/grafana/`). |
| **Streamlit & Plotly** | Four-page interactive analytics and operations UI (`dashboards/`). |
| **Docker & Docker Compose** | Containerizes `python-app`, `postgres`, `kafka`, `kafka-ui`, `minio`, `minio-init`, `metrics-api`, `prometheus`, `grafana`, and `dashboard`. |
| **pytest, Ruff & GitHub Actions** | Unit, integration, and data-quality tests (`tests/`), linting, dbt build checks, and CI validation (`.github/workflows/ci.yml`). |

---

## 4. System Architecture

The system separates ingestion, streaming, Medallion storage, analytical transformation, orchestration, observability, and presentation across containerized services on the `app-network` Docker bridge network.

```mermaid
flowchart TB
    PG[("PostgreSQL\nvehicle_recall_records")] --> ING["Ingestion Service\n(app/services/ingestion_service.py)"]
    API["NHTSA API\nrecallsByVehicle"] --> ING
    ING --> PROD["AsyncKafkaProducer\n(app/streaming/producer.py)"]
    PROD --> KRAW[["Kafka: nhtsa.recalls.raw"]]
    KRAW --> CONS["Kafka Consumer\n(app/streaming/consumer.py)"]
    CONS -- "Malformed / 5x Failed" --> KDLQ[["Kafka DLQ: nhtsa.recalls.dlq"]]
    CONS --> BRONZE["MinIO Bronze\nlakehouse/raw/ingestion_date=YYYY-MM-DD/"]
    CONS --> DUCKRAW[("DuckDB: nhtsa_recalls")]

    BRONZE --> SILV["Silver Service\n(app/services/silver_service.py)"]
    SILV --> MPARQ["MinIO Silver Parquet\nlakehouse/silver/"]
    SILV --> MQUAR["MinIO Quarantine\nlakehouse/quarantine/"]
    SILV --> MMET["MinIO Quality Metrics\nlakehouse/quality_metrics/"]
    SILV --> DUCKSILV[("DuckDB: silver_recall_records\nduplicate_recall_records\nquarantine_recall_records\nsilver_quality_metrics")]

    DUCKSILV --> DBT["dbt-duckdb\n(dbt/models/)"]
    DBT --> DUCKGOLD[("DuckDB Gold\ndim_*, fact_vehicle_recalls, gold_*")]

    PREF["Prefect Flow\n(orchestration/pipeline_flow.py)"] -. "Orchestrates" .-> ING
    PREF -. "Orchestrates" .-> SILV
    PREF -. "Orchestrates" .-> DBT
    PREF --> DUCKRUN[("DuckDB: pipeline_runs")]

    DUCKGOLD --> ST["Streamlit Dashboards\n(dashboards/app.py :8501)"]
    MAPI["Metrics API :9091\n(monitoring/metrics_api.py)"] --> PROM["Prometheus :9090"]
    PROM --> GRAF["Grafana :3000"]
```

---

## 5. End-to-End Implementation

### 5.1 Configuration, Logging & Entrypoint
- **[app/core/config.py](file:///c:/Projects_NeST/Vehicle_recall/app/core/config.py)**: `Settings.from_env()` loads all PostgreSQL, Kafka, MinIO, DuckDB, and concurrency settings from environment variables. Note that `bronze_prefix` defaults to `"raw/ingestion_date"`.
- **[app/core/logging.py](file:///c:/Projects_NeST/Vehicle_recall/app/core/logging.py)** & **[app/core/exceptions.py](file:///c:/Projects_NeST/Vehicle_recall/app/core/exceptions.py)**: Provide structured stdout logging (`get_logger`) and domain exceptions (`IngestionError`, `StreamingError`, `StorageError`, `ValidationError`).
- **[app/main.py](file:///c:/Projects_NeST/Vehicle_recall/app/main.py)**: Confirmed CLI and Docker entrypoint (`CMD ["python", "-m", "app.main"]` in `Dockerfile`), supporting `--mode all|ingest|silver|consume`.

### 5.2 Data Source & Ingestion
- **[app/ingestion/postgres_source.py](file:///c:/Projects_NeST/Vehicle_recall/app/ingestion/postgres_source.py)**: `get_vehicle_data()` queries `SELECT DISTINCT maketxt, modeltxt, yeartxt FROM vehicle_recall_records WHERE ... IS NOT NULL`.
- **[app/ingestion/nhtsa_client.py](file:///c:/Projects_NeST/Vehicle_recall/app/ingestion/nhtsa_client.py)**: `fetch_recalls_for_vehicle()` calls `https://api.nhtsa.gov/recalls/recallsByVehicle` with URL-encoded query parameters, 30s timeout, and 3-attempt retry with linear backoff.
- **[app/services/ingestion_service.py](file:///c:/Projects_NeST/Vehicle_recall/app/services/ingestion_service.py)**: `run_ingestion()` starts `start_consumer()` concurrently, fetches NHTSA payloads bounded by `asyncio.Semaphore(cfg.api_concurrency)`, publishes to Kafka, and sets `drain_event` to wait for the consumer to flush.

### 5.3 Kafka Streaming & Dead-Letter Queue
- **[app/streaming/producer.py](file:///c:/Projects_NeST/Vehicle_recall/app/streaming/producer.py)**: `AsyncKafkaProducer` configures `acks="all"`, `retries=cfg.kafka_max_retries` (default `5`), `StringKeySerializer`, and `JsonSerializer`, bridging `kafka-python` callbacks to `asyncio.Future`.
- **[app/streaming/consumer.py](file:///c:/Projects_NeST/Vehicle_recall/app/streaming/consumer.py)**: `start_consumer()` polls `nhtsa.recalls.raw` in batches (`enable_auto_commit=False`). `_process_record_with_retry()` decodes JSON, retries MinIO + DuckDB writes up to `5` times, routes malformed JSON or retry-exhausted messages to `nhtsa.recalls.dlq` with error metadata, and commits Kafka offsets after batch completion.

### 5.4 Bronze Layer (MinIO)
- **[app/repositories/minio_repository.py](file:///c:/Projects_NeST/Vehicle_recall/app/repositories/minio_repository.py)**:
  - `resolve_bronze_prefix()` suffixes `=YYYY-MM-DD/` (current UTC date) when `bronze_prefix` ends with `ingestion_date` (resolving `"raw/ingestion_date"` to `"raw/ingestion_date=2026-12-15/"`).
  - Consumer writes unmodified API JSON to `raw/ingestion_date=YYYY-MM-DD/<run_id>_p<partition>_o<offset>.json`.
  - `read_bronze_records()` lists `.json` files recursively under the resolved prefix (optionally filtered by `run_id`), extracts `Results`/`results`, and attaches `_source_object`.
- **[app/read_bronze.py](file:///c:/Projects_NeST/Vehicle_recall/app/read_bronze.py)**: Standalone helper loading extracted Bronze records into DuckDB table `bronze_recall_records`.

### 5.5 Data Cleaning, Validation, Quarantine & Silver Layer
Orchestrated by `run_silver_pipeline()` in **[app/services/silver_service.py](file:///c:/Projects_NeST/Vehicle_recall/app/services/silver_service.py)**:
- **Standardization ([app/processing/standardization.py](file:///c:/Projects_NeST/Vehicle_recall/app/processing/standardization.py))**: `Manufacturer`, `Make`, `Model` are trimmed, whitespace-collapsed, and lowercased (`standardize_identifier`); `Component`, `Summary`, `Consequence`, `Remedy`, `Notes`, `NHTSACampaignNumber`, `NHTSAActionNumber` retain original casing (`clean_whitespace`).
- **Type Parsing ([app/processing/type_parsers.py](file:///c:/Projects_NeST/Vehicle_recall/app/processing/type_parsers.py))**:
  - `parse_date_value()`: parses `ReportReceivedDate` (`%d/%m/%Y`, `%Y/%m/%d`, `%Y-%m-%d`, `%Y%m%d`, `%m/%d/%Y`) into native Python `date` (stored as Arrow `date32` in Parquet).
  - `parse_int_value()`: validates `ModelYear` (`1900` to `current_year + 2`) and optional affected-count columns as nullable `Int64`.
  - `parse_boolean_value()`: maps `parkIt`, `parkOutSide`, `overTheAirUpdate` (`[]`, `None`, `""`, `"unknown"` → `None`/`NULL`; never coerces `[]` to `False`).
- **Validation & Quarantine ([app/validation/rules.py](file:///c:/Projects_NeST/Vehicle_recall/app/validation/rules.py))**: Fills missing `NHTSAActionNumber` with `"N/A"`. Records missing `NHTSACampaignNumber`, (`Manufacturer` and `Make`), `Model`, or `ModelYear`, or containing malformed dates/numerics/booleans, are quarantined with all original values and `rejection_reasons` to `quarantine/run_id=<run_id>/quarantined_records.json` and DuckDB `quarantine_recall_records`.
- **Deduplication & Fingerprinting ([app/processing/deduplication.py](file:///c:/Projects_NeST/Vehicle_recall/app/processing/deduplication.py))**: Deduplicates on `("NHTSACampaignNumber", "Make", "Model", "ModelYear", "Component")`; stores duplicate rows in `silver/duplicates/duplicates.parquet` and DuckDB `duplicate_recall_records`; computes SHA-256 `record_fingerprint` and classifies `NEW`, `MODIFIED`, or `UNCHANGED` against prior `silver_recall_records`.
- **Silver Outputs & Metrics ([app/validation/quality_metrics.py](file:///c:/Projects_NeST/Vehicle_recall/app/validation/quality_metrics.py))**: Writes `silver/recalls/recalls.parquet` and `silver/recalls/year=<ModelYear>/recalls.parquet`, updates DuckDB `silver_recall_records`, and persists run metrics to `quality_metrics/run_id=<run_id>/metrics.json`, `quality_metrics/latest.json`, and DuckDB `silver_quality_metrics`.

### 5.6 Gold Layer (`dbt/` + DuckDB)
- **[dbt/models/staging/stg_silver_recalls.sql](file:///c:/Projects_NeST/Vehicle_recall/dbt/models/staging/stg_silver_recalls.sql)**: Reads `source('recall', 'silver_recall_records')`.
- **Marts (`dbt/models/marts/`)**:
  - Dimensions: `dim_manufacturer`, `dim_vehicle`, `dim_recall_component`, `dim_date`
  - Fact: `fact_vehicle_recalls` (grain: campaign, make, model, model year, component)
  - Aggregates: `gold_recall_summary`, `gold_manufacturer_recall_summary`, `gold_yearly_recall_trends`, `gold_model_year_recall_summary`
- **Tests ([dbt/models/schema.yml](file:///c:/Projects_NeST/Vehicle_recall/dbt/models/schema.yml))**: `unique`, `not_null`, and `relationships` tests across staging, dimension, and fact models.

### 5.7 Orchestration, Monitoring & Dashboards
- **Prefect ([orchestration/pipeline_flow.py](file:///c:/Projects_NeST/Vehicle_recall/orchestration/pipeline_flow.py), [orchestration/tasks.py](file:///c:/Projects_NeST/Vehicle_recall/orchestration/tasks.py))**: `recall_pipeline()` runs `ingestion_task` → `bronze_validation_task` → `silver_task` → `dbt_run_task` → `dbt_test_task` → `gold_validation_task`, then calls `PipelineMetricsRepository.record_success()` (or `record_failure()`).
- **Monitoring ([monitoring/](file:///c:/Projects_NeST/Vehicle_recall/monitoring/))**: `metrics_api.py` (FastAPI on `:9091`) serves `/health`, `/status`, and `/metrics` using `MetricsCollector.snapshot()`. Prometheus (`:9090`) scrapes `metrics-api:9091` every 15s, and Grafana (`:3000`) renders `monitoring/grafana/dashboards/pipeline_health.json`.
- **Streamlit Dashboards ([dashboards/app.py](file:///c:/Projects_NeST/Vehicle_recall/dashboards/app.py))**: Four pages (`executive_overview.py`, `recall_analytics.py`, `data_quality.py`, `pipeline_monitoring.py`) querying DuckDB via `dashboards/duckdb_queries.py`.

---

## 6. Data Flow and Processing Logic

```mermaid
flowchart LR
    A["PostgreSQL\nvehicle_recall_records"] --> B["NHTSA API\nrecallsByVehicle"]
    B --> C["Kafka\nnhtsa.recalls.raw"]
    C -- "Valid JSON" --> D["MinIO Bronze\nraw/ingestion_date=YYYY-MM-DD/"]
    C -- "Invalid / 5x Retry Fail" --> E["Kafka DLQ\nnhtsa.recalls.dlq"]
    D --> F["Silver Cleaning & Rules"]
    F -- "Invalid" --> G["MinIO Quarantine\n& DuckDB quarantine_recall_records"]
    F -- "Duplicate Key" --> H["MinIO Duplicates\n& DuckDB duplicate_recall_records"]
    F -- "Canonical Valid" --> I["MinIO Silver Parquet\n& DuckDB silver_recall_records"]
    I --> J["dbt-duckdb\ndim_* / fact_vehicle_recalls / gold_*"]
    J --> K["Streamlit Dashboards (:8501)"]
    F --> L["Quality Metrics\n(MinIO + DuckDB)"]
    D & I & J & L --> M["Metrics API (:9091) -> Prometheus -> Grafana (:3000)"]
```

---

## 7. Infrastructure and Deployment

Defined in [docker-compose.yml](file:///c:/Projects_NeST/Vehicle_recall/docker-compose.yml) and [Dockerfile](file:///c:/Projects_NeST/Vehicle_recall/Dockerfile) on bridge network `app-network`:

| Service | Image / Build | Ports | Volumes / Purpose |
|---|---|---|---|
| `python-app` | `Dockerfile` (`CMD ["python", "-m", "app.main"]`) | `8000` | Mounts `./app:/app/app` and `./duckDB:/app/duckDB` |
| `postgres` | `postgres:16-alpine` | `5432` | `postgres_data` (`appdb`, `appuser`) |
| `kafka` | `apache/kafka:4.1.1` | `29092` | `kafka_data` (`9092` internal, `29092` external) |
| `kafka-ui` | `provectuslabs/kafka-ui:latest` | `8080` | Kafka topic & consumer group UI |
| `minio` | `pgsty/silo:RELEASE.2026-11-12T00-00-00Z` | `9000`, `9001` | `minio_data` (S3 API & Console) |
| `minio-init` | `pgsty/mc:RELEASE.2026-11-12T00-00-00Z` | — | Creates `lakehouse` bucket |
| `metrics-api` | `Dockerfile` (`uvicorn monitoring.metrics_api:app`) | `9091` | Mounts `./duckDB:/app/duckDB` |
| `prometheus` | `prom/prometheus:v3.5.0` | `9090` | Mounts `./monitoring/prometheus.yml` |
| `grafana` | `grafana/grafana:12.2.0` | `3000` | `grafana_data` + provisioned datasources & dashboard |
| `dashboard` | `Dockerfile` (`streamlit run dashboards/app.py`) | `8501` | Mounts `./duckDB:/app/duckDB:ro` |

---

## 8. Project Gap Analysis

Comparison of `Docs/data project_2_automotive.pdf` against the actual codebase:

| Reference Requirement (PDF) | Current Implementation | Status | Identified Gap |
|---|---|---|---|
| **NHTSA Bulk ZIP & Data Dictionary (pp. 3, 7)** | Uses 20-record PostgreSQL sample + `recallsByVehicle` API (`app/ingestion/`) | **Not Implemented** | Bulk ZIP download, data dictionary parsing, and `recallsByCampaignNumber` endpoint are not implemented (scoped out by user). |
| **Redpanda Streaming Broker (pp. 2, 4, 7)** | Uses Apache Kafka 4.1.1 (`docker-compose.yml`, `app/streaming/`) | **Completed (Substituted)** | Implemented with Apache Kafka instead of Redpanda per user architecture decision. |
| **Kafka Producer, Consumer, Retries & DLQ (p. 7)** | `AsyncKafkaProducer` (`retries=5`) & `consumer.py` (`nhtsa.recalls.dlq`) | **Completed** | Implemented in code; live broker/DLQ execution not verified in this review. |
| **Bronze Storage, Partitioning & Metadata (pp. 4–5, 7–8)** | Writes `raw/ingestion_date=YYYY-MM-DD/<run_id>_p<p>_o<o>.json` | **Partially Implemented** | No separate `source_metadata.json` file; `resolve_bronze_prefix()` limits reads to current UTC date (`=YYYY-MM-DD/`), so multi-day historical replay requires passing an explicit prefix. |
| **Silver Cleaning, Types, Duplicates, Quarantine & Metrics (pp. 5, 8)** | Modular `app/processing/`, `app/validation/`, `app/services/silver_service.py` | **Completed** | Implemented in code with unit/integration tests; live run counts depend on runtime execution. |
| **Gold Models & dbt Tests (pp. 5–6, 8)** | `dbt/models/marts/` (`dim_*`, `fact_vehicle_recalls`, `gold_*`) + `schema.yml` | **Partially Implemented** | Model names differ slightly from PDF examples (`dim_recall_component`, `fact_vehicle_recalls`, `gold_manufacturer_recall_summary`, `gold_yearly_recall_trends`); `agg_component_trends` and `PotentialNumberOfUnitsAffected` metrics are absent because `recallsByVehicle` omits affected vehicle counts. |
| **Prefect Orchestration & Retries (pp. 8–9)** | `orchestration/pipeline_flow.py` & `tasks.py` | **Completed** | Implemented with task dependencies, retries, and `pipeline_runs` logging; `PipelineMetricsRepository.record_failure()` has a bug referencing undefined `result["run_id"]` on line 79. |
| **GitHub Actions CI (p. 9)** | `.github/workflows/ci.yml` | **Completed** | Runs `ruff`, `pytest`, CI DuckDB fixture, `dbt compile`, `dbt build`, and `docker compose build`. |
| **Prometheus & Grafana Monitoring (pp. 2, 9–10)** | `monitoring/metrics_api.py`, `metrics_collector.py`, `pipeline_health.json` | **Partially Implemented** | `MetricsCollector.snapshot()` reads `silver_count`/`gold_count` from DuckDB and `bronze_count` from `MetricsCollector._bronze_counts()` (summing all JSON files in today's `ingestion_date` folder rather than the latest successful `run_id` in `pipeline_runs`). |
| **Four Streamlit/Plotly Dashboards (pp. 9–10)** | `dashboards/app.py` + 4 pages (`executive_overview`, `recall_analytics`, `data_quality`, `pipeline_monitoring`) | **Partially Implemented** | Four pages exist, but component-trend-over-time and affected-vehicle KPIs are limited by the sample API schema. |

---

## 9. Conclusion

The codebase implements an end-to-end Medallion pipeline from PostgreSQL and NHTSA APIs through Apache Kafka, MinIO, DuckDB, dbt, Prefect, Prometheus/Grafana, Streamlit, and GitHub Actions.

- **Key Achievements:** Clean modular separation in `app/`, bounded Kafka retries with DLQ (`nhtsa.recalls.dlq`), date-partitioned Bronze JSON, typed Silver Parquet with quarantine and quality metrics, dbt Gold star schema with tests, Prefect flow orchestration, and containerized monitoring/dashboards.
- **Remaining Gaps to Address:**
  1. Fix `PipelineMetricsRepository.record_failure()` (`monitoring/metrics_repository.py` line 79) where `result["run_id"]` is referenced without `result` in scope.
  2. Align `MetricsCollector.snapshot()` (`monitoring/metrics_collector.py`) to report `bronze_count`, `silver_count`, and `gold_count` from the latest successful `pipeline_runs` record when multiple runs occur on the same date.
  3. Clean up the duplicate `app/duckDB` file (since `docker-compose.yml` mounts `./duckDB`).
  4. Execute `pytest`, `dbt build`, and end-to-end Docker runs in the target environment to verify runtime behavior.
