# Recall Analytics dbt Project

This project builds Gold tables from the existing `main.silver_recall_records`
table in DuckDB.

Set the database path:

```powershell
$env:DUCKDB_PATH="C:/Projects_NeST/Vehicle_recall/duckDB"
$env:DBT_PROFILES_DIR="C:/Projects_NeST/Vehicle_recall/dbt"
```

Create `dbt/profiles.yml` locally from `dbt/profiles.yml.example`, or export
the profile path through `DBT_PROFILES_DIR`.

Run the project:

```powershell
dbt deps --project-dir dbt --profiles-dir dbt
dbt debug --project-dir dbt --profiles-dir dbt
dbt build --project-dir dbt --profiles-dir dbt
dbt test --project-dir dbt --profiles-dir dbt
```

The models create the following Gold tables in the existing DuckDB database:

- `dim_manufacturer`
- `dim_vehicle`
- `dim_recall_component`
- `dim_date`
- `fact_vehicle_recalls`
- `gold_recall_summary`
- `gold_manufacturer_recall_summary`
- `gold_yearly_recall_trends`
- `gold_model_year_recall_summary`
