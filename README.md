<<<<<<< HEAD
# Automotive Recall Data Engineering & Analytics Platform

An end-to-end **Medallion Data Engineering Platform** built on US NHTSA vehicle recall data using **Python, PostgreSQL, Apache Kafka, MinIO, DuckDB, dbt, Prefect, Prometheus, Grafana, Streamlit, Plotly, Docker, and GitHub Actions**.

> **Important Scope Notes:**
> - **Simulated Streaming:** NHTSA does not provide a live event stream. Apache Kafka simulates streaming using records polled from the NHTSA API.
> - **Sample Dataset:** Current ingestion uses a **20-record sample** in PostgreSQL (`vehicle_recall_records`) to drive API queries. Dashboard metrics reflect this sample scope.

---

## Verified Complete Execution Guide

### 1. Start infrastructure and application services

```powershell
docker compose up -d postgres kafka kafka-ui minio minio-init
docker compose up -d metrics-api prometheus grafana dashboard
```

### 2. Run one complete pipeline execution

Set the Prefect API and DuckDB path, then run the orchestrated flow:

```powershell
$env:PREFECT_API_URL="http://127.0.0.1:4200/api"
$env:DUCKDB_PATH="C:/Projects_NeST/Vehicle_recall/duckDB"
.\venv\Scripts\python.exe -m orchestration.run_pipeline
```

The flow executes PostgreSQL ingestion, NHTSA API retrieval, Kafka processing,
Bronze validation, Silver processing, dbt run, dbt tests, and Gold validation.

### 3. Run individual phases for debugging

```powershell
.\venv\Scripts\python.exe -m app.main --mode ingest
.\venv\Scripts\python.exe -m app.clean_silver
.\venv\Scripts\python.exe -m app.verify_silver
dbt run --project-dir dbt --profiles-dir dbt
dbt test --project-dir dbt --profiles-dir dbt
```

### 4. Start the local Prefect UI

```powershell
.\venv\Scripts\prefect.exe server start --host 127.0.0.1 --port 4200
```

Open `http://127.0.0.1:4200`.

### 5. Inspect DuckDB

Open the persistent DuckDB file and run:

```sql
SHOW TABLES;
SELECT COUNT(*) FROM main.silver_recall_records;
SELECT COUNT(*) FROM main.fact_vehicle_recalls;
SELECT * FROM main.gold_recall_summary;
SELECT * FROM main.gold_manufacturer_recall_summary ORDER BY recall_count DESC;
SELECT * FROM main.gold_model_year_recall_summary ORDER BY model_year;
SELECT * FROM main.pipeline_runs ORDER BY started_at DESC;
```

### 6. Access dashboards and monitoring

- Streamlit: `http://localhost:8501`
- Metrics API health: `http://localhost:9091/health`
- Metrics API status: `http://localhost:9091/status`
- Prometheus metrics: `http://localhost:9091/metrics`
- Prometheus UI: `http://localhost:9090`
- Grafana: `http://localhost:3000`
- Kafka UI: `http://localhost:8080`

Grafana development credentials default to `admin` / `admin`.

### 7. Run validation

```powershell
.\venv\Scripts\ruff.exe check app dashboards monitoring orchestration scripts tests
.\venv\Scripts\python.exe -m pytest -q
docker compose config
dbt build --project-dir dbt --profiles-dir dbt
docker compose build python-app metrics-api dashboard
```

## Architecture Documentation

Detailed technical architecture, data flow diagrams (DFD), end-to-end pipeline sequence, Gold star schema, and the target project directory structure are maintained in:

- **[Docs/arch/README.md](Docs/arch/README.md)** — General Architecture, Technical Detailed Architecture, Data Flow Diagram, End-to-End Sequence, and Target Structure.

---

## Technology Stack

| Layer | Technology |
|---|---|
| **Sample Source & API** | PostgreSQL 16, Python (`requests`, `asyncio`) |
| **Streaming Broker** | Apache Kafka 4.1.1, Kafka UI |
| **Data Lake (Bronze / Silver / Quarantine)** | MinIO (`lakehouse` bucket: `raw/`, `silver/`, `quarantine/`, `quality_metrics/`) |
| **Data Processing & Analytical DB** | `pandas`, `pyarrow` (Parquet), DuckDB |
| **Gold Modelling** | `dbt-duckdb` |
| **Orchestration & CI/CD** | Prefect, GitHub Actions |
| **Monitoring & Dashboards** | Prometheus, Grafana, Streamlit, Plotly |
| **Containerization** | Docker & Docker Compose |

---

## Current Project Status

- **Phase 1 – NHTSA Dataset & API Integration:** Implemented
- **Phase 2 – Kafka Producer & Consumer:** Implemented (DLQ & bounded retries planned in target architecture)
- **Phase 3 – Bronze Storage (MinIO):** Implemented (`ingestion_date=` partitioning & metadata planned)
- **Phase 4 – Silver Data Cleaning:** Implemented in `app/clean_silver.py` (pending verification & modularization)
- **Phase 5 – Gold Modelling (dbt + DuckDB):** Pending
- **Phase 6 – Prefect, Monitoring & CI/CD:** Pending
- **Phase 7 – Streamlit & Plotly Dashboards:** Pending

---

## Quick Start (Current Layout)

1. **Start infrastructure containers:**
   ```powershell
   docker compose up -d postgres kafka minio minio-init kafka-ui
   ```
2. **Run ingestion (Postgres → NHTSA API → Kafka → MinIO Bronze & DuckDB):**
   ```powershell
   .\venv\Scripts\python.exe -m app.main
   ```
3. **Run Silver data cleaning & verification:**
   ```powershell
   .\venv\Scripts\python.exe -m app.clean_silver
   .\venv\Scripts\python.exe -m app.verify_silver
   ```
=======
# Recall-record-project
>>>>>>> 1a7c940f2830c1df7d3c6dedece0e2757f7c8e1b
