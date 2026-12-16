# Recall Streamlit Dashboard

Start the dashboard locally:

```powershell
$env:DUCKDB_PATH="C:/Projects_NeST/Vehicle_recall/duckDB"
.\venv\Scripts\python.exe -m streamlit run dashboards/app.py
```

Open http://localhost:8501.

Start it with Docker Compose:

```powershell
docker compose up -d --build dashboard
```

The dashboard reads only existing Gold and pipeline metric tables from DuckDB.
