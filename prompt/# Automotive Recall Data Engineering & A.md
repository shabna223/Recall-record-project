# Automotive Recall Data Engineering & Analytics Platform – Project Completion

Act as a Senior Data Engineer, Python Developer, and DevOps Engineer experienced in Python, Kafka, MinIO, Docker, PostgreSQL, DuckDB, dbt, Prefect, Prometheus, Grafana, Streamlit, Plotly, and GitHub Actions.

I am a fresher Data Engineer. Help me complete my existing Automotive Recall Data Engineering & Analytics Platform.

## 1. Project Context

The project uses vehicle recall data from the US National Highway Traffic Safety Administration (NHTSA).

I downloaded the NHTSA bulk recall dataset but used only **20 sample records** because the original dataset is very large.

These records are stored in PostgreSQL and used to retrieve make, model, and model year information for calling the NHTSA recall APIs.

The API responses are published to Kafka using a producer. A consumer reads the messages and stores the original API responses in MinIO.

Important: NHTSA does not provide a continuous live event stream. Kafka simulates streaming using records retrieved through API calls.

## 2. Technologies and Architecture

Use only these existing technologies:

- Python – API extraction and data processing.
- PostgreSQL – sample dataset storage.
- Kafka – KRaft, producer, consumer, message broker, retries and DLQ.
- MinIO – data lake storage.
- Docker – containerization.
- DuckDB – analytical database.
- dbt – data transformation and Gold modelling.
- Prefect – orchestration.
- Prometheus and Grafana – monitoring.
- Streamlit and Plotly – dashboards.
- GitHub Actions – CI/CD and validation.

The project follows Medallion Architecture:

**Bronze:** Store original API responses as JSON in MinIO without modifying the source data.

**Silver:** Extract records from Bronze, clean, standardize, validate and deduplicate them. Store valid records as Parquet and invalid records in a separate MinIO quarantine location with rejection reasons.

**Gold:** Build business-ready analytical models using dbt and DuckDB.

**DataOps:** Orchestrate the pipeline using Prefect, implement monitoring using Prometheus/Grafana, and automate validation using GitHub Actions.

**Dashboards:** Build four Streamlit/Plotly dashboards.

## 3. Current codebase matured level

- Phase 1 – NHTSA dataset and API integration: drafted.
- Phase 2 – Kafka producer and consumer: drafted; verify retries and DLQ.
- Phase 3 – Bronze storage in MinIO: drafted; verify metadata, partitioning and replay requirements.
- Phase 4 – Silver data cleaning.
- Phase 5 – Gold modelling
- Phase 6 – Prefect and DataOps
- Phase 7 – Dashboards


## 4. First Step – Inspect My Existing Codebase

Before modifying anything:

1. Read the uploaded project PDF completely and get the complete context and indention.
2. Prepare a codebase generation plan that need to follow each and every phases that need to have proper integrations.
follow the codebase standard, don't give garbage of codes, refer the existing codebase i have given
3. Inspect all existing Python files, Dockerfile, Docker Compose, configurations, dependencies and database structures.
4. Understand the existing producer, consumer, API extraction, MinIO and DuckDB implementations.
4. Identify completed functionality, missing requirements, bugs and architectural issues.
5. Prepare a concise implementation plan based on the actual code.

Do not assume something is missing without inspecting it. Preserve working code and existing Docker configurations. Do not unnecessarily rewrite existing components.

## 5. Phase 4 – Complete Silver Data Cleaning

Read raw JSON files from MinIO bucket `lakehouse`, under the existing Bronze prefix `raw/`.

The API response contains `count`, `message`, and `results`. Extract the recall records from `results` and convert them into a pandas DataFrame.

Implement the following cleaning requirements:

**A. Manufacturer and model standardization**
- Remove leading/trailing whitespace.
- Convert manufacturer and model values to lowercase.
- Preserve internal spaces and meaningful text.

**B. String cleaning**
- Clean unnecessary whitespace and inconsistent strings.
- Do not unnecessarily modify summary, consequence, remedy or defect descriptions.
- Never remove spaces between words.

**C. Dates**
- Identify date columns.
- Convert valid dates to `YYYY/MM/DD`.
- Handle missing and malformed dates appropriately.
- Use appropriate date types in Parquet.

**D. Numeric fields**
- Convert ModelYear and affected vehicle counts to appropriate numeric types.
- Validate values and identify malformed or invalid records.
- Avoid unnecessary VARCHAR representations.

**E. Missing values**
- Fill missing `NHTSAActionNumber` values with `N/A`.
- Do not blindly replace all null values.
- Preserve legitimate optional missing values.

**F. Boolean fields**
- Handle `parkIt`, `parkOutSide`, and `overTheAirUpdate`.
- Some API records may contain empty arrays (`[]`) instead of actual Boolean values.
- Inspect the source representation before conversion.
- Store actual Boolean TRUE/FALSE values where supported.
- Treat unknown or missing values as NULL rather than automatically converting them to FALSE.

**G. Duplicate detection**
- Define an appropriate business key based on the actual NHTSA schema.
- Identify duplicates and retain results for demonstration.
- Do not silently discard duplicates.
- Prevent duplicate campaigns from being double-counted in Gold.

**H. New and modified records**
- Implement record fingerprinting or comparison using existing source fields.
- Identify new, modified and unchanged records.
- Do not invent historical changes when previous snapshots are unavailable.

### Data Quality

Generate metrics for every Silver processing run:

- Total records read.
- Valid records.
- Rejected records.
- Duplicate records identified.
- Null values.
- Data quality pass percentage.
- Processing timestamp and duration.

### Quarantine

Use the existing MinIO bucket with separate logical prefixes:

- `raw/` – Bronze.
- `silver/` – Valid cleaned Parquet.
- `quarantine/` – Invalid records.
- `quality_metrics/` – Processing metrics.

Each quarantined record must retain its original values and include:

- Rejection reason.
- Processing timestamp.
- Source file/object reference.
- Relevant validation information.

Capture multiple rejection reasons when applicable. Never silently discard invalid records or modify Bronze data.

### Silver Verification

Before proceeding, verify:

- Bronze JSON reading.
- Extraction of records from `results`.
- All cleaning and type conversions.
- Duplicate identification.
- New/modified record handling.
- Quarantine records with rejection reasons.
- Valid Parquet files stored in MinIO.
- Data quality metrics generated.

Use pandas for cleaning and DuckDB for inspecting and validating Parquet files where appropriate.

## 6. Phase 5 – Gold Using dbt and DuckDB

After Silver is verified, create these models:

**Dimensions**
- `dim_manufacturer`
- `dim_vehicle`
- `dim_component`
- `dim_date`

**Fact**
- `fact_recalls`

**Aggregates**
- `agg_manufacturer_recalls`
- `agg_component_trends`

Also support monthly and yearly recall trends.

Gold must support:
- Recall counts by manufacturer.
- Recalls by model and model year.
- Monthly/yearly recall trends.
- Recalls by component and defect.
- Potentially affected vehicles by manufacturer.
- Manufacturer comparisons.
- Frequently reported safety issues.

Define model grain, primary keys and relationships carefully to avoid double-counting campaigns and affected vehicles.

Implement dbt tests for uniqueness, not-null fields and relationships. Document the models and business definitions.

## 7. Phase 6 – Prefect and DataOps

Create a Prefect workflow with dependencies:

1. NHTSA ingestion.
2. New/modified record detection.
3. Kafka publishing.
4. Bronze storage.
5. Bronze-to-Silver processing.
6. Silver-to-Gold dbt execution.
7. Data quality validation.

Implement retries, failure handling, execution history, logging, source freshness and processing duration.

Create GitHub Actions workflows for Python tests, data quality checks, dbt validation and pipeline validation.

## 8. Monitoring – Prometheus and Grafana

Monitor actual pipeline metrics:

- Last successful ingestion.
- Records received, processed and rejected.
- Bronze, Silver and Gold record counts.
- Data quality pass percentage.
- Pipeline execution time.
- Failed jobs and retry counts.
- Kafka consumer lag.
- Source data freshness.

Build Grafana dashboards using real pipeline metrics.

## 9. Phase 7 – Four Streamlit/Plotly Dashboards

**Dashboard 1 – Recall Overview**
- Total recall campaigns and affected vehicles.
- Monthly recall trends.
- Top manufacturers.
- Recalls by model year.

**Dashboard 2 – Manufacturer Analysis**
- Manufacturer comparisons.
- Manufacturer/model breakdown.
- Historical trends.
- Affected vehicles by manufacturer.

**Dashboard 3 – Component and Defect Analysis**
- Frequently affected components.
- Common defect descriptions.
- Recall distribution by component.
- Component trends over time.

**Dashboard 4 – Data Engineering Operations**
- Ingestion status.
- Records received, processed and rejected.
- Bronze/Silver/Gold counts.
- Data quality percentage.
- Execution time, failures and retries.
- Kafka consumer lag.
- Source freshness.

Provide filters for manufacturer, model, model year, component and recall date.

Use Gold datasets for business dashboards and actual pipeline metrics for the operations dashboard.

## 10. Strict Development Instructions

- Follow the uploaded project document as the source of truth.
- Use only the technologies specified above.
- Continue using the existing 20-record sample dataset.
- Never claim sample results represent the complete NHTSA dataset.
- Inspect existing code before changing it.
- Preserve working functionality and Docker configurations.
- Do not introduce unnecessary technologies or complexity.
- Do not modify unrelated files.
- Explain implementations in beginner-friendly language.
- Provide complete updated files when modifications are needed.
- Explain file locations, dependencies, execution commands and verification steps.
- Never claim something works without testing it or clearly stating that it remains unverified.

## 11. Working Approach

Work incrementally, one phase at a time.

**Start by inspecting the complete project document and existing codebase.**

Then report:
1. Existing implementation.
2. Missing requirements.
3. Technical loopholes.
4. Files requiring modifications.
5. Implementation plan.

After the assessment, start with **Phase 4 – Silver Data Cleaning**.

Do not start Gold, Prefect, monitoring or dashboards until Silver has been completed and verified.

The final objective is a working end-to-end Automotive Recall Data Engineering & Analytics Platform following the uploaded project document and using my existing 20-record sample dataset.