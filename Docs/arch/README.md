# Automotive Recall Management Platform — Architecture Documentation

> **Status:** Architecture Review & Planning Document (No application refactoring executed yet)
> **Scope Note:** Current ingestion uses a **20-record sample** stored in PostgreSQL (`vehicle_recall_records`) to query NHTSA APIs. Kafka simulates streaming from API polling/daily datasets rather than a live NHTSA event feed.

---

## 1. General Architecture

The platform follows a **Medallion Architecture (Bronze → Silver → Gold)** backed by containerized infrastructure (`Docker Compose`), event-driven simulation (`Apache Kafka`), S3-compatible object storage (`MinIO`), analytical SQL (`DuckDB` + `dbt`), workflow orchestration (`Prefect`), observability (`Prometheus` + `Grafana`), CI/CD (`GitHub Actions`), and interactive BI (`Streamlit` + `Plotly`).

```mermaid
flowchart TB
    subgraph Sources["01. External & Sample Data Sources"]
        PG["PostgreSQL\n(vehicle_recall_records - 20 sample records)"]
        NHTSA["NHTSA Recall API\n(recallsByVehicle)"]
    end

    subgraph Ingestion["02. Ingestion & Streaming Layer"]
        EXT["Python Async Extractor\n(app/ingestion/)"]
        KPROD["Async Kafka Producer\n(app/streaming/producer.py)"]
        KAFKA["Apache Kafka\nTopic: nhtsa.recalls.raw"]
        DLQ["Kafka Dead-Letter Topic\nTopic: nhtsa.recalls.dlq"]
        KCONS["Kafka Batch Consumer\n(app/streaming/consumer.py)"]
    end

    subgraph Lakehouse["03. MinIO Data Lake (Bucket: lakehouse)"]
        BRONZE["Bronze: raw/\nImmutable Raw JSON"]
        SILVER["Silver: silver/\nCleaned Typed Parquet"]
        QUAR["Quarantine: quarantine/\nInvalid Records + Reasons"]
        DQM["Quality Metrics: quality_metrics/\nRun-Level JSON Telemetry"]
    end

    subgraph Analytics["04. Analytical Warehouse & Modeling"]
        DUCK["DuckDB Analytical Engine\n(./duckDB)"]
        DBT["dbt-duckdb Gold Layer\n(dim_*, fact_recalls, agg_*)"]
    end

    subgraph DataOps["05. Orchestration, Monitoring & CI/CD"]
        PREF["Prefect Orchestrator\n(Retries, Dependencies, Freshness)"]
        PROM["Prometheus + Grafana\n(Pipeline & Lag Metrics)"]
        GHA["GitHub Actions\n(pytest, DQ, dbt validation)"]
    end

    subgraph Serving["06. Presentation Layer"]
        ST["Streamlit + Plotly\n(4 Interactive Dashboards)"]
    end

    PG --> EXT
    NHTSA --> EXT
    EXT --> KPROD
    KPROD --> KAFKA
    KAFKA --> KCONS
    KCONS -- "Poison / Exhausted Retries" --> DLQ
    KCONS -- "Original API JSON" --> BRONZE
    KCONS -- "Raw Envelope" --> DUCK
    BRONZE --> SILVER
    BRONZE --> QUAR
    BRONZE --> DQM
    SILVER --> DUCK
    DUCK --> DBT
    DBT --> DUCK
    DUCK --> ST
    DQM --> PROM
    PROM --> ST
    PREF -. "Orchestrates" .-> EXT
    PREF -. "Orchestrates" .-> SILVER
    PREF -. "Orchestrates" .-> DBT
    GHA -. "Validates" .-> SILVER
    GHA -. "Validates" .-> DBT
```

---

## 2. Technical Detailed Architecture

### 2.1 Target Python Application & Container Topology

This diagram shows the internal modular boundaries of `app/`, the repository abstractions, and how they communicate with Docker services over `app-network`.

```mermaid
flowchart LR
    subgraph ContainerApp["Container: python-app (Python 3.12)"]
        START["app/start.py\n(CLI / Entrypoint)"]

        subgraph Core["app/core/"]
            CFG["config.py\n(Settings / Env Vars)"]
            LOG["logging.py\n(Structured Logger)"]
            EXC["exceptions.py\n(Domain Exceptions)"]
        end

        subgraph Services["app/services/"]
            INGS["ingestion_service.py"]
            SILS["silver_service.py"]
        end

        subgraph IngMod["app/ingestion/"]
            PGSRC["postgres_source.py"]
            NHTSAC["nhtsa_client.py"]
        end

        subgraph StreamMod["app/streaming/"]
            PROD["producer.py"]
            CONS["consumer.py"]
        end

        subgraph ProcVal["app/processing/ & app/validation/"]
            STD["standardization.py"]
            TYP["type_parsers.py"]
            DEDUP["deduplication.py\n(Fingerprint + Keys)"]
            RULES["rules.py\n(Quarantine Reasons)"]
            QM["quality_metrics.py"]
        end

        subgraph Repos["app/repositories/"]
            MINIOR["minio_repository.py"]
            DUCKR["duckdb_repository.py"]
        end

        MON["app/monitoring/metrics.py\n(Prometheus Exporter)"]
    end

    subgraph DockerInfra["Docker Services (app-network)"]
        PGDB[("postgres-db\nPort 5432")]
        KFK[["kafka-broker\n9092 / 29092"]]
        MNIO[("minio-storage\n9000 / 9001")]
        DDB[("Mounted ./duckDB\n/app/duckDB")]
        PROMC["Prometheus / Grafana"]
    end

    START --> INGS
    START --> SILS
    INGS --> PGSRC
    INGS --> NHTSAC
    INGS --> PROD
    INGS --> CONS
    SILS --> MINIOR
    SILS --> STD
    SILS --> TYP
    SILS --> DEDUP
    SILS --> RULES
    SILS --> QM
    SILS --> DUCKR

    PGSRC --> PGDB
    PROD --> KFK
    CONS --> KFK
    CONS --> MINIOR
    CONS --> DUCKR
    MINIOR --> MNIO
    DUCKR --> DDB
    MON --> PROMC
    Core -. "Shared by all" .-> Services
```

### 2.2 Layer Responsibilities & Boundaries

| Layer | Directory / Module | Responsibility | Forbidden / Boundary Rule |
|---|---|---|---|
| **Entrypoint** | `app/start.py` | Parses CLI/mode (`ingest`, `consume`, `silver`) and invokes services | No business logic or SQL |
| **Core** | `app/core/` | Typed config (`Settings`), structured logging, custom exceptions | Zero dependency on business domains |
| **Ingestion** | `app/ingestion/` | Queries Postgres sample vehicles and calls NHTSA HTTP API | Does not write to MinIO or DuckDB |
| **Streaming** | `app/streaming/` | Async Kafka producer, batch consumer, bounded retries, DLQ routing | Does not transform/clean recall fields |
| **Processing** | `app/processing/` | Pure stateless functions: text/date/numeric/bool cleaning, fingerprinting | Zero network or disk I/O |
| **Validation** | `app/validation/` | Multi-reason validation rules and run-level DQ metrics calculation | Zero network or disk I/O |
| **Repositories** | `app/repositories/` | MinIO object read/write and DuckDB table persistence | No cleaning or business rules |
| **Services** | `app/services/` | Coordinates end-to-end Ingestion and Silver workflows | Delegates I/O to repositories |
| **Gold (dbt)** | `dbt/models/` | Star schema (`dim_*`, `fact_recalls`, `agg_*`) and dbt tests | Reads only Silver tables/Parquet |
| **Dashboards** | `dashboards/` | 4 Streamlit/Plotly pages reading Gold + operational metrics | Read-only consumer of Gold & metrics |

---

## 3. Data Flow Diagram (DFD)

The Data Flow Diagram illustrates how records move from source extraction through Bronze, Silver, Quarantine, Metrics, and Gold without losing lineage or double-counting campaigns.

```mermaid
flowchart TD
    A["PostgreSQL: vehicle_recall_records\n(Distinct Make, Model, ModelYear)"] --> B["NHTSA API Client\nGET recallsByVehicle"]
    B --> C["Kafka Topic: nhtsa.recalls.raw\nKey: make-model-year | Value: Raw JSON"]

    C --> D{"Consumer Batch\nDeserialization & Write"}
    D -- "Transient Error\n(Retries Exhausted)" --> E["Kafka DLQ: nhtsa.recalls.dlq\nPayload + Error Context"]
    D -- "Valid JSON" --> F["MinIO Bronze: lakehouse/raw/\ningestion_date=YYYY-MM-DD/*.json"]
    D -- "Audit Envelope" --> G["DuckDB: nhtsa_recalls"]

    F --> H["Silver Extractor\nParse Results Array + Attach _source_object"]
    H --> I["Standardization & Type Parsing\nLowercase Make/Model, Preserve Descriptions\nDATE, Int64, Boolean ([] -> NULL), N/A ActionNumber"]

    I --> J{"Validation Rules\n(Required Fields, Date, Numeric, Bool)"}
    J -- "1+ Violations" --> K["MinIO Quarantine: lakehouse/quarantine/\nOriginal Record + Reasons + Timestamp + Source"]
    J -- "1+ Violations" --> K2["DuckDB: quarantine_recall_records"]

    J -- "Valid Records" --> L["Business Key Deduplication\n(Campaign, Make, Model, Year, Component)"]
    L -- "Duplicate Copies" --> M["MinIO: silver/duplicates/duplicates.parquet\nDuckDB: duplicate_recall_records"]
    L -- "Canonical Records" --> N["SHA-256 Fingerprinting\nCompare vs Prior Silver Snapshot\n(NEW / MODIFIED / UNCHANGED)"]

    N --> O["MinIO Silver Parquet\nsilver/recalls/recalls.parquet & year=YYYY/"]
    N --> P["DuckDB: silver_recall_records"]

    J --> Q["Quality Metrics Engine\nTotal, Valid, Rejected, Duplicates, Nulls, Pass %"]
    Q --> R["MinIO: quality_metrics/latest.json\nDuckDB: silver_quality_metrics"]

    P --> S["dbt Staging: stg_silver_recalls"]
    S --> T["Gold Dimensions\ndim_manufacturer, dim_vehicle, dim_component, dim_date"]
    S --> U["Gold Fact & Aggregates\nfact_recalls, agg_manufacturer_recalls, agg_component_trends"]
    U --> V["Streamlit + Plotly Dashboards\n(Pages 1-4)"]
```

---

## 4. End-to-End Pipeline Sequence

The end-to-end daily/on-demand execution sequence orchestrated by Prefect (Phase 6 target flow, built on top of the Phase 1–5 components):

```mermaid
sequenceDiagram
    autonumber
    actor User as Scheduler / Prefect
    participant PG as PostgreSQL
    participant API as NHTSA API
    participant KP as Kafka Producer
    participant K as Apache Kafka
    participant KC as Kafka Consumer
    participant M as MinIO (lakehouse)
    participant SP as Silver Pipeline
    participant D as DuckDB
    participant DBT as dbt Core
    participant MON as Prometheus / Grafana
    participant UI as Streamlit Dashboards

    User->>PG: 1. Fetch distinct sample vehicles (20 records)
    PG-->>User: Make, Model, ModelYear list
    User->>API: 2. Concurrent GET recallsByVehicle
    API-->>KP: 3. Raw JSON responses (Count, Message, Results)
    KP->>K: 4. Publish async to nhtsa.recalls.raw (acks=all)
    K-->>KC: 5. Poll batch of messages
    alt Processing Failure after Retries
        KC->>K: Route failed message to nhtsa.recalls.dlq
    else Success
        KC->>M: 6. Store immutable JSON in raw/ingestion_date=YYYY-MM-DD/
        KC->>D: 7. Log raw envelope in nhtsa_recalls
        KC->>K: 8. Commit consumer offset
    end

    User->>SP: 9. Trigger Bronze-to-Silver transformation
    SP->>M: 10. Read raw/**/*.json
    SP->>SP: 11. Clean, validate, deduplicate, fingerprint
    SP->>M: 12. Write silver/*.parquet, quarantine/*.json, quality_metrics/*.json
    SP->>D: 13. Sync silver_recall_records, duplicates, quarantine, metrics

    User->>DBT: 14. Trigger dbt run & dbt test (Silver -> Gold)
    DBT->>D: 15. Build dim_*, fact_recalls, agg_* & run schema tests
    DBT-->>User: 16. Validation gate pass/fail

    SP->>MON: 17. Emit run counts, DQ pass %, duration, freshness
    KC->>MON: 18. Export consumer lag & DLQ counts
    UI->>D: 19. Query Gold marts (Dashboards 1-3)
    UI->>MON: 20. Query operational metrics (Dashboard 4)
```

---

## 5. Gold Star Schema (Target Design for Phase 5)

```mermaid
erDiagram
    fact_recalls {
        string recall_fact_key PK
        string nhtsa_campaign_number
        string manufacturer_key FK
        string vehicle_key FK
        string component_key FK
        date report_received_date FK
        string nhtsa_action_number
        int potential_units_affected
        boolean park_it
        boolean park_outside
        boolean over_the_air_update
        string change_status
        string record_fingerprint
    }
    dim_manufacturer {
        string manufacturer_key PK
        string manufacturer_name
    }
    dim_vehicle {
        string vehicle_key PK
        string make
        string model
        int model_year
    }
    dim_component {
        string component_key PK
        string component_name
    }
    dim_date {
        date date_key PK
        int year
        int month
        int quarter
        string year_month
    }

    dim_manufacturer ||--o{ fact_recalls : "has"
    dim_vehicle ||--o{ fact_recalls : "affects"
    dim_component ||--o{ fact_recalls : "involves"
    dim_date ||--o{ fact_recalls : "reported_on"
```

---

## 6. Target Directory Structure

See the full proposed directory tree and file migration mapping in the Architecture Assessment. Summary of top-level modules:

- `app/core/` — Centralized `Settings`, structured logging, custom exceptions.
- `app/ingestion/` — PostgreSQL sample reader and async NHTSA API client.
- `app/streaming/` — `AsyncKafkaProducer`, batch `KafkaConsumer`, DLQ routing, Bronze writer.
- `app/processing/` & `app/validation/` — Pure stateless Silver cleaning, type parsing, deduplication, fingerprinting, quarantine rules, and quality metrics.
- `app/repositories/` — MinIO S3 and DuckDB data access layers.
- `app/services/` — `ingestion_service.py` and `silver_service.py`.
- `dbt/` — Gold star schema models, schema tests, and business definitions.
- `orchestration/` — Prefect flows and tasks.
- `dashboards/` — Four Streamlit + Plotly pages.
- `tests/` & `.github/workflows/` — `pytest` unit/integration/DQ tests and CI pipeline.
