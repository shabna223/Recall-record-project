# Prefect Pipeline Orchestration

This package runs the existing ingestion, Bronze, Silver, dbt, and Gold
validation stages in sequence.

Start infrastructure first:

```powershell
docker compose up -d postgres kafka minio minio-init kafka-ui
```

Run one pipeline execution:

```powershell
.\venv\Scripts\python.exe -m orchestration.run_pipeline
```

Optional local Prefect server and UI:

```powershell
prefect server start
```

From another terminal, serve the daily deployment:

```powershell
$env:PREFECT_API_URL="http://127.0.0.1:4200/api"
.\venv\Scripts\python.exe -m orchestration.run_pipeline --serve
```

Open the Prefect UI at `http://127.0.0.1:4200`.
