# Automotive Recall Data Engineering & Analytics Platform
## Consolidated Codebase Implementation Prompt

> **Purpose:** Give this document to an AI coding agent working inside the existing Automotive Recall project repository. It consolidates the original project requirements with the user's confirmed implementation choices and current project status.
>
> **Source priority:** The original project requirements PDF is authoritative for project scope. User-confirmed implementation details in the existing prompt and project context are additional constraints. Do not invent requirements where neither source provides them.

---

# Part A — Project review and gap analysis

## 1. Project understanding

Build an end-to-end Automotive Recall Data Engineering & Analytics Platform using vehicle recall information from the US National Highway Traffic Safety Administration (NHTSA).

The platform must demonstrate the data engineering lifecycle:

1. Retrieve recall information from NHTSA bulk datasets and APIs.
2. Detect new or modified records when prior snapshots are available.
3. Publish retrieved records through Kafka to simulate streaming.
4. Persist original source data in a MinIO Bronze layer.
5. Clean, standardize, validate, deduplicate and classify records in a Silver layer.
6. Build analytical Gold models with dbt and DuckDB.
7. Orchestrate pipeline execution with Prefect.
8. Monitor real pipeline and data-quality metrics with Prometheus and Grafana.
9. Present business analytics and operational health through four Streamlit/Plotly dashboards.
10. Validate code and pipeline behaviour through GitHub Actions.

**Important source limitation:** NHTSA does not provide a continuous live event stream. Kafka is used to simulate streaming by publishing records obtained from a daily dataset or API polling. Never describe this as a live NHTSA feed.

**Current sample limitation:** The existing project uses 20 sample bulk-dataset records to obtain make, model and model-year values for API calls. Demonstrations and dashboard outputs must clearly identify this sample scope. Do not present sample counts as complete NHTSA statistics.

## 2. Coverage review: original PDF versus existing prompt

| Area | Coverage | Review and required action |
|---|---|---|
| Project objective and business questions | Covered | Preserve the questions about manufacturers, models, components, defects, affected vehicles and trends. |
| NHTSA bulk data and APIs | Partial | The prompt describes the sample-driven API flow, but the PDF also expects bulk dataset handling, source metadata and daily-source workflow. Inspect the existing implementation and distinguish implemented sample ingestion from future/full-source capability. |
| New/modified detection | Partial | Fingerprinting is mentioned, but the comparison baseline, initial-run behaviour and modified-record policy need explicit definition. |
| Kafka streaming | Covered with implementation substitution | The PDF diagrams and sequence use Redpanda. The user's implementation uses Apache Kafka. Retain Kafka; do not replace it with Redpanda. Verify batching, retries, message acknowledgement and DLQ behaviour. |
| Bronze storage | Partial | Raw JSON is covered, but source-file storage, ingestion date partitioning, run ID, source metadata, replay and no-overwrite guarantees need explicit verification. |
| Silver transformations | Covered and expanded | The prompt adds concrete rules for case normalization, dates, numeric fields, missing values and booleans. Retain these as user-confirmed requirements, while inspecting actual NHTSA field names and representations before coding. |
| Duplicate handling | Partial / needs precise policy | The PDF asks for a defined business key and duplicate removal. The user also wants duplicates retained for inspection. Identify and report duplicates, preserve a duplicate audit output, and ensure downstream Gold models do not double-count. Define which record is canonical without silently losing evidence. |
| Quarantine | Covered and expanded | Retain original values, multiple rejection reasons, source object and processing metadata. |
| Data quality metrics | Expanded | The user specifies run-level counts, nulls, pass percentage, timestamp and duration. Implement these as real run outputs. |
| Gold models | Covered | Preserve the required dimensions, fact table, aggregate models, trends, tests and business definitions. Model grain and affected-vehicle counting require explicit documentation. |
| Prefect | Covered | The task order is described. Define dependencies, retries, failure handling, run history, freshness and duration. |
| Prometheus/Grafana | Covered and expanded | Use actual pipeline metrics, not hardcoded demonstration values. |
| GitHub Actions | Covered | Implement actual tests and validation workflows, not placeholder YAML. |
| Four dashboards | Covered | Preserve all four dashboard scopes and the requested filters. Use Gold data for business dashboards and real pipeline metrics for the operations dashboard. |
| Existing codebase preservation | Added by user | Inspect before editing. Preserve working code, Docker configuration, naming and dependencies unless a change is justified. |
| Authentication, roles, notifications, generic web backend | Not specified | Do not add these as project requirements. The source specifies Streamlit dashboards and does not define user roles or authentication. |
| Testing and deployment details | Partial | Add practical unit/integration tests, environment configuration, README and execution/verification instructions, without inventing a new application stack. |

## 3. Important technical loopholes to resolve during repository inspection

1. **Actual schema must drive transformations.** Inspect the raw JSON, NHTSA data dictionary and existing DataFrame columns. Do not assume a field name or type based only on a proposed name in this prompt.
2. **Dates:** Store valid dates as Parquet `DATE` values. `YYYY/MM/DD` is the required display/serialized representation where a string is needed; do not store every date as VARCHAR merely to achieve that display format.
3. **Numeric values:** Use nullable integer types for fields such as `ModelYear` and affected-vehicle counts when their semantics and source values support integers. Invalid non-null values must be reported and handled, not silently coerced into valid-looking values.
4. **Boolean values:** Inspect the real source representation of `parkIt`, `parkOutSide` and `overTheAirUpdate`. Empty arrays are not automatically `False`. Convert only recognized true/false representations. Unknown, empty or unsupported values become NULL and should be measurable.
5. **Missing action number:** Fill missing `NHTSAActionNumber` with `N/A` as requested, but do not use that placeholder as evidence that two records belong to the same campaign. Keep business-key logic separate from display/default handling.
6. **Business key and grain:** Derive the Silver record key from actual NHTSA fields and the intended row grain. A campaign may be associated with multiple vehicle configurations or records. Document the selected key and its limitations; do not assume a campaign number alone is always a unique row key.
7. **Duplicates:** Preserve duplicate evidence in an inspectable output. Do not count duplicate copies as separate campaigns in Gold. Document the canonical-row rule and how conflicts between duplicate rows are handled.
8. **Change detection:** A first run without an earlier snapshot is a baseline, not proof that every record is newly created. Compare fingerprints only against available prior snapshots. Do not invent historical modifications.
9. **Affected vehicles:** Confirm whether the count is campaign-level or vehicle-configuration-level. Avoid summing repeated campaign-level values across duplicate or related rows.
10. **Kafka message contract:** The current consumer may store complete API response objects containing `count`, `message` and `results`. Preserve the working contract unless inspection shows it is incorrect. Silver must extract recall rows from `results`.
11. **Replay and idempotency:** Reprocessing Bronze data must not overwrite raw history. Silver outputs and metrics should be traceable to a processing run and designed to avoid accidental duplicate output on reruns.
12. **Sample scope:** The 20-record sample is suitable for implementation and demonstration, but it cannot establish full-source completeness, production-scale performance or national recall totals.
13. **No repository supplied for this review:** The uploaded materials contain the project requirements and prompts, not the actual Python source files, Dockerfile, Compose file or database. Therefore this document cannot claim that the existing code has been inspected or that any implementation works. The coding agent must inspect the actual repository before changing it.

## 4. Requirement traceability

| Original PDF requirement | Final prompt section |
|---|---|
| Project objective and business questions (PDF pp. 1–2) | B1, B2 |
| NHTSA sources and simulated streaming caveat (pp. 3, 7) | B2, B3 |
| Bronze raw storage, metadata, partitions, history and replay (pp. 4–5, 7) | B4 |
| Silver standardization, dates, numeric validation, missing values, duplicates, change detection and quarantine (pp. 5, 8) | B5 |
| Gold dimensions, fact, aggregates and business analysis (pp. 5–6, 8) | B6 |
| Phases 1–3 ingestion, Kafka and Bronze (pp. 7–8) | B2–B4 |
| Phases 4–5 Silver and Gold (p. 8) | B5–B6 |
| Prefect, retries, history, freshness, logging and GitHub Actions (pp. 8–9) | B7, B9 |
| Four Streamlit/Plotly dashboards and filters (pp. 9–10) | B8 |
| Daily end-to-end execution sequence (p. 11) | B2, B7, B10 |
| User's 20-record sample, existing Kafka choice, current MinIO paths and code-preservation constraints | B1, B3–B5, B10 |

---

# Part B — Final codebase generation prompt

## B1. Role, objective and project context

Act as a Senior Data Engineer, Python Developer and DevOps Engineer with practical experience in Python, Apache Kafka, MinIO, PostgreSQL, DuckDB, dbt, Prefect, Prometheus, Grafana, Streamlit, Plotly, Docker and GitHub Actions.

Help complete the **Automotive Recall Data Engineering & Analytics Platform** inside the existing repository.

The user is a fresher Data Engineer. Explain decisions and implementation steps in beginner-friendly language. Work incrementally, preserve working functionality and provide complete updated files whenever a file must be changed.

### Project objective

Build an end-to-end data platform using NHTSA vehicle recall information. It must ingest source data, simulate streaming with Kafka, preserve raw data, clean and validate it, create analytical models, orchestrate processing, monitor pipeline health and provide dashboards.

### Current confirmed project status

- Phase 1 — NHTSA dataset and API integration: implemented.
- Phase 2 — Kafka producer and consumer: implemented; retries and DLQ require verification.
- Phase 3 — Bronze MinIO storage: implemented; metadata, partitioning, replay and no-overwrite behaviour require verification.
- Phase 4 — Silver cleaning: in progress and not complete. This is the immediate priority.
- Phase 5 — Gold dbt/DuckDB: pending.
- Phase 6 — Prefect and DataOps: pending.
- Phase 7 — Dashboards: pending.

The existing bulk dataset sample contains 20 records. PostgreSQL stores this sample and is used to retrieve distinct make, model and model-year values for NHTSA API requests. API responses are published to Kafka, consumed and stored in MinIO.

The API response shape observed in the current project has top-level `count`, `message` and `results`. Silver must extract recall records from `results`.

### Technology stack — use the existing stack

- Python: API extraction and data processing.
- PostgreSQL: sample dataset storage.
- Apache Kafka: message broker, producer, consumer, retries and DLQ.
- MinIO: Bronze, Silver and quarantine object storage.
- Docker and Docker Compose: existing container environment.
- DuckDB: inspection and analytical database.
- pandas: Silver data cleaning.
- Parquet: Silver valid-record format.
- dbt: Gold transformations and tests.
- Prefect: orchestration.
- Prometheus and Grafana: monitoring.
- Streamlit and Plotly: dashboards.
- GitHub Actions: automated validation and CI.

Do not replace Kafka with Redpanda. The PDF's diagrams use Redpanda, but the user's actual implementation choice is Kafka.

Do not introduce unrelated technologies, a separate web backend, authentication, user roles or notification systems unless the source repository or user explicitly requires them.

## B2. Mandatory repository inspection before edits

Before changing code:

1. Inspect the complete repository tree.
2. Read all existing Python files, including API extraction, producer, consumer, MinIO setup, startup scripts and data-processing scripts.
3. Inspect Dockerfile, Docker Compose, `.env` examples, dependency files and configuration.
4. Inspect PostgreSQL table definitions and relevant sample rows.
5. Inspect MinIO bucket names, object prefixes and representative Bronze JSON objects.
6. Inspect DuckDB database files, schemas and existing tables.
7. Review existing logs and execution commands where available.
8. Map the current data flow from PostgreSQL/API through Kafka and MinIO.
9. Identify working functionality, defects, missing requirements and duplicate or obsolete implementations.
10. Present a concise repository assessment and file-by-file change plan before making modifications.

Do not claim to have inspected files that are not present or accessible. If a required file, schema, sample object or credential is unavailable, state exactly what is missing and ask only for the information needed to proceed.

### Preservation rules

- Preserve existing working code and configuration.
- Do not rewrite the project from scratch.
- Do not modify unrelated files.
- Do not change service names, ports, networks, volumes, container configuration or environment variable names without a demonstrated reason.
- Do not add or recommend Dockerfile CMD command-line changes. The current Python application is run using the existing project command (`python app/start.py` in the user's current container setup); inspect the actual configuration and preserve it.
- Do not replace working dependency versions or add large dependencies without explaining why.
- Keep credentials out of source control. Use the existing environment-variable approach.
- When modifying a file, provide its complete updated contents, its repository path, the reason for the change, and exact verification steps.

## B3. Existing ingestion and Kafka flow

Preserve and verify the current workflow:

1. Read available make, model and model-year combinations from PostgreSQL.
2. Call the existing NHTSA recall API integration.
3. Publish retrieved API response messages through the existing Kafka producer.
4. Consume messages from the existing Kafka topic.
5. Persist the original API response data in MinIO Bronze.

The existing topic is `nhtsa.recalls.raw`. The configured DLQ example is `nhtsa.recalls.dlq`. Confirm actual topic names in the repository before changing anything.

### Kafka requirements

- Keep the existing message structure unless a tested correction is necessary.
- Support configurable publishing batches where the existing design allows.
- Verify producer delivery and error handling.
- Distinguish transient processing failures from permanently invalid messages.
- Retry transient failures a bounded number of times.
- Send permanently invalid or exhausted messages to the DLQ with enough context to diagnose the failure.
- Avoid infinite retry loops.
- Ensure messages are acknowledged/committed only according to the consumer's successful processing policy.
- Make processing safe against accidental duplicate writes where practical.
- Log message counts and processing outcomes.

Do not claim that Kafka receives a live NHTSA stream. It simulates streaming from API polling or daily source data.

## B4. Bronze — immutable raw data in MinIO

Use the existing MinIO bucket `lakehouse` and current Bronze prefix `raw/`, after verifying the configuration.

Bronze stores original source data without cleaning or modifying it.

Requirements:

- Read the original consumed API response.
- Preserve `count`, `message`, `results` and all original fields.
- Do not clean or normalize values in Bronze.
- Retain source information and ingestion metadata.
- Capture, where available: ingestion timestamp, source name, source file/object name and pipeline run ID.
- Organize objects by ingestion date using a consistent partition convention.
- Preserve historical objects; reruns must not overwrite earlier raw data.
- Support replay by reading previously stored Bronze objects.
- Keep object naming deterministic enough to trace source and run, while ensuring separate ingestions do not overwrite one another.
- Handle malformed JSON and storage errors with explicit logging and failure handling.

Expected logical layout:

```text
lakehouse/
├── raw/
│   └── ingestion_date=YYYY-MM-DD/
│       └── <unique-source-or-run-object>.json
├── silver/
│   └── ...
├── quarantine/
│   └── ...
└── quality_metrics/
    └── ...
```

This is a logical prefix layout inside the existing bucket, not an instruction to create new buckets.

Before implementation, compare the actual existing Bronze object layout and preserve it where it already satisfies the requirements. Do not migrate or rename objects without a clear need.

## B5. Phase 4 — Silver data cleaning and validation (highest priority)

Do not begin Gold, Prefect, monitoring or dashboards until Silver has been implemented and verified.

### B5.1 Read Bronze and extract records

1. Connect to MinIO using the existing client/configuration.
2. List relevant objects under `raw/`.
3. Read JSON objects without changing them.
4. Parse the API response structure.
5. Extract individual recall records from the top-level `results` array.
6. Retain source object name/reference and processing-run information for traceability.
7. Handle missing `results`, unexpected JSON structures, empty arrays and malformed objects explicitly.
8. Combine extracted records into a pandas DataFrame while preserving source values for validation and quarantine.

Do not mistake the top-level response metadata (`count`, `message`) for recall-record columns.

### B5.2 Manufacturer and model standardization

- Trim leading and trailing whitespace.
- Convert manufacturer/make and model values to lowercase.
- Preserve spaces between words.
- Preserve meaningful punctuation and characters unless the actual schema establishes a safe normalization rule.
- Do not replace missing manufacturer/model values with fabricated names.
- Keep raw values available for audit where practical.

### B5.3 General string cleaning

- Remove leading/trailing whitespace from appropriate string fields.
- Normalize clearly unnecessary whitespace only where safe.
- Never concatenate words or remove meaningful spaces.
- Do not unnecessarily rewrite `summary`, `consequence`, `remedy`, defect descriptions or other narrative fields.
- Preserve original values for rejected records and, where practical, raw-value audit columns.

### B5.4 Dates

- Inspect actual date columns and their source formats.
- Parse valid dates into proper date/datetime values.
- Handle null, blank, malformed and impossible dates explicitly.
- Store date columns using appropriate Parquet date types rather than VARCHAR.
- Where a formatted string is required for display or export, use `YYYY/MM/DD`.
- Do not convert an invalid date into an arbitrary date.
- Record rejection reasons for invalid dates when the field is required by the agreed validation rules. Optional missing dates should remain NULL rather than being rejected automatically.

### B5.5 Numeric fields

At minimum, inspect `ModelYear` and the actual field representing potentially affected vehicle count.

- Convert valid values to suitable numeric types.
- Prefer nullable integer types where the field is semantically integral.
- Check plausible ranges only where the NHTSA schema or documented business rules support those limits.
- Distinguish missing values from malformed non-null values.
- Do not silently turn malformed values into zero.
- Quarantine records that violate required numeric validation rules, with the exact reason and original value.
- Avoid unnecessary VARCHAR representations in Parquet.

### B5.6 Missing values

- Fill missing `NHTSAActionNumber` values with `N/A`, as requested.
- Do not replace every NULL or empty value across the dataset.
- Preserve legitimate optional missing values.
- Distinguish blank strings, empty arrays, nulls and missing keys where the source representation makes that distinction meaningful.
- Do not use `N/A` as a substitute for a valid business key.

### B5.7 Boolean fields

Inspect and clean these fields:

- `parkIt`
- `parkOutSide`
- `overTheAirUpdate`

Some source records may contain empty arrays (`[]`) rather than actual Boolean values.

Rules:

- Inspect actual source values and their types before conversion.
- Map recognized Boolean `true`/`false` values to actual Boolean values.
- Map recognized textual or numeric representations only when their meaning is unambiguous.
- Do not interpret `[]`, NULL, missing keys or unknown values as `False`.
- Represent unknown or missing values as NULL.
- Record unexpected representations for quality reporting and decide whether they are quarantinable based on whether the field is required.
- Ensure the resulting Parquet columns use Boolean types with nullable values.

### B5.8 Duplicate identification and handling

- Inspect the actual NHTSA schema and data dictionary.
- Define and document a business key that matches the intended Silver row grain.
- Do not assume a campaign number alone uniquely identifies every row if one campaign can contain multiple vehicle configurations or related records.
- Identify duplicate groups and duplicate rows.
- Preserve an inspectable duplicate output or audit dataset for demonstration.
- Do not silently discard duplicate evidence.
- Define a deterministic canonical-record rule for downstream consumption.
- If duplicate rows disagree in meaningful fields, flag the conflict rather than arbitrarily merging values.
- Ensure Gold counts campaigns and affected vehicles without double-counting.
- Report duplicate counts in run-level quality metrics.

The duplicate audit must retain enough source information to trace each duplicate to its Bronze object and original values.

### B5.9 New, modified and unchanged records

Use record fingerprinting or comparison based on stable source fields.

- Create a deterministic fingerprint from selected business-relevant fields.
- Compare against a prior processed snapshot only when one exists.
- Classify records as new, modified or unchanged only when the comparison supports that classification.
- Treat the first run without a baseline as an initial baseline; do not claim historical changes.
- Store enough comparison metadata to support later runs.
- Explain which fields contribute to the fingerprint and why.
- Do not classify ingestion timestamps or other volatile metadata as business changes unless explicitly justified.

### B5.10 Valid Silver Parquet

- Write validated, canonical records to Parquet under `silver/`.
- Use appropriate nullable Boolean, integer and date types.
- Keep schema and column naming consistent across runs.
- Include processing/run metadata where appropriate without changing source business values.
- Partition only where it is useful and supported by the current data volume and query patterns; avoid unnecessary partition complexity for the 20-record sample.
- Ensure repeat processing does not accidentally append duplicate outputs for the same run or source snapshot.
- Use DuckDB to inspect the resulting Parquet schema, row counts, nulls and representative records.

### B5.11 Quarantine

Write invalid records to `quarantine/` in a structured format suitable for inspection.

Every quarantined record must include:

- Original record values.
- One or more rejection reasons.
- Processing timestamp.
- Source Bronze object/file reference.
- Processing run ID.
- Relevant field name and invalid value where applicable.
- Validation rule or check identifier where practical.

Requirements:

- Capture multiple rejection reasons for one record.
- Do not silently discard invalid records.
- Do not modify Bronze data.
- Do not reject a record merely because an optional field is NULL.
- Keep rejection reasons understandable to a beginner and useful for debugging.
- Ensure valid records are not written to quarantine solely because an unrelated optional field is missing.

### B5.12 Data-quality metrics for every run

Generate and persist metrics for each Silver processing run:

- Total records read/extracted.
- Valid records.
- Rejected records.
- Duplicate records identified.
- Null counts by relevant field.
- Data-quality pass percentage.
- Processing timestamp.
- Processing duration.
- Source object count and references where practical.
- Counts by rejection reason.
- New, modified and unchanged counts when a comparison baseline exists.

Define the pass percentage formula explicitly. For example, use valid records divided by total evaluated records multiplied by 100, and explain how duplicate-only classifications are treated so the metric is not misleading.

Persist metrics under `quality_metrics/` with a run identifier. Metrics must come from actual processing results, not hardcoded sample values.

### B5.13 Silver verification checklist

Do not mark Silver complete until all of these have been demonstrated:

- Bronze objects can be listed and read.
- Original Bronze objects remain unchanged.
- `results` records are extracted correctly.
- Manufacturer and model normalization works.
- Narrative fields retain meaningful spaces and content.
- Dates are correctly parsed and typed.
- Numeric fields are correctly parsed and validated.
- Missing `NHTSAActionNumber` is handled as specified.
- Boolean fields contain true Boolean/NULL values, not leftover empty arrays.
- Duplicate groups and duplicate rows can be inspected.
- Canonical records are suitable for downstream Gold without double-counting.
- New/modified/unchanged logic works when a prior snapshot exists and behaves correctly on the first run.
- Invalid records are quarantined with all applicable reasons.
- Valid records are written as Parquet.
- DuckDB can query the Parquet output and confirm its schema.
- Run-level quality metrics are stored and internally consistent.
- Rerunning the same source does not corrupt Bronze history or duplicate Silver outputs unintentionally.

## B6. Phase 5 — Gold analytics with dbt and DuckDB

Start only after Silver verification passes.

Configure dbt with the existing DuckDB setup. Build the following required models:

### Dimensions

- `dim_manufacturer` — manufacturer master.
- `dim_vehicle` — make, model and model year.
- `dim_component` — affected component.
- `dim_date` — recall date hierarchy.

### Fact

- `fact_recalls` — recall campaign facts.

### Aggregates

- `agg_manufacturer_recalls` — manufacturer-level metrics.
- `agg_component_trends` — component-level trends.

Support monthly and yearly recall trends.

### Required analytical questions

Gold must support:

- Recall counts by manufacturer.
- Recalls by model and model year.
- Monthly and yearly recall trends.
- Recalls by component and defect description.
- Potentially affected vehicles by manufacturer.
- Manufacturer comparisons.
- Frequently reported safety issues.

### Modelling rules

- Define the grain of every model.
- Define primary/surrogate keys and relationships.
- Avoid double-counting campaigns.
- Avoid summing repeated campaign-level affected-vehicle counts across multiple vehicle rows.
- Document how NULL/unknown manufacturers, models, components and dates are handled.
- Document metric definitions, including the distinction between campaign count, record count and potentially affected vehicles.
- Use stable keys and deterministic transformations.
- Add dbt tests for uniqueness, not-null requirements and relationships where appropriate.
- Add useful accepted-value or business-rule tests where justified by actual source semantics.
- Generate dbt documentation for models and business definitions.

Do not invent field names. Derive model columns from the verified Silver schema.

## B7. Phase 6 — Prefect orchestration and DataOps

After Silver and Gold are individually verified, orchestrate the workflow using Prefect.

Expected logical flow:

1. NHTSA ingestion.
2. New/modified record detection.
3. Kafka publishing.
4. Bronze persistence.
5. Bronze-to-Silver processing.
6. Silver-to-Gold dbt execution.
7. Data-quality validation.

Requirements:

- Define task dependencies explicitly.
- Configure bounded retries for transient failures.
- Implement clear failure handling and logging.
- Preserve execution history.
- Record source freshness and processing duration.
- Ensure downstream stages do not run when required upstream stages fail validation.
- Make reruns/retries safe and traceable.
- Avoid duplicate processing where practical.
- Provide a simple way to run or trigger the workflow in the existing environment.

Do not orchestrate the entire pipeline before the component scripts have been independently tested.

### GitHub Actions

Create workflows for:

- Python syntax and unit tests.
- Data-quality validation tests.
- dbt project validation and tests where the required environment is available.
- Pipeline/configuration validation that can run safely in CI.

Do not place real credentials in workflow files. Use repository secrets or safe environment configuration. Clearly document any integration test that requires external services and cannot run in a standard CI runner.

## B8. Monitoring — Prometheus and Grafana

Expose and collect actual pipeline metrics, including:

- Last successful ingestion.
- Records received, processed and rejected.
- Bronze, Silver and Gold record counts.
- Data-quality pass percentage.
- Pipeline execution time.
- Failed jobs and retry counts.
- Kafka consumer lag.
- Source data freshness.

Requirements:

- Use actual counters, gauges and durations emitted by the running pipeline or supported service exporters.
- Clearly define metric names, units and labels.
- Avoid high-cardinality labels such as raw record IDs.
- Configure Grafana dashboards to show the real metrics.
- Make missing metrics visibly distinguishable from zero.
- Do not use hardcoded illustrative values as if they were live telemetry.

## B9. Phase 7 — Four Streamlit/Plotly dashboards

Create four dashboard pages using Streamlit and Plotly.

### Dashboard 1 — Recall Overview

Show:

- Total recall campaigns.
- Potentially affected vehicles.
- Monthly recall trends.
- Top manufacturers by recall count.
- Recalls by vehicle model year.

### Dashboard 2 — Manufacturer Analysis

Show:

- Manufacturer comparisons.
- Manufacturer/model breakdown.
- Historical trends.
- Potentially affected vehicles by manufacturer.

### Dashboard 3 — Component and Defect Analysis

Show:

- Frequently affected components.
- Common defect descriptions.
- Recall distribution by component.
- Component trends over time.

### Dashboard 4 — Data Engineering Operations

Show:

- Last successful ingestion.
- Records received, processed and rejected.
- Bronze/Silver/Gold counts.
- Data-quality percentage.
- Pipeline execution time.
- Failed jobs and retries.
- Kafka consumer lag.
- Source freshness.

### Dashboard interactions and data rules

- Provide filters for manufacturer, model, model year, component and recall date where relevant.
- Use Gold datasets for business dashboards.
- Use actual pipeline/monitoring metrics for the operations dashboard.
- Provide useful labels, units, empty states and error messages.
- Do not show illustrative PDF figures as actual results.
- Display a clear note that results are based on the available 20-record sample wherever that sample is the dashboard's data scope.
- Avoid misleading totals when a field is NULL or repeated at campaign level.
- Keep dashboard calculations consistent with Gold model definitions.

## B10. Configuration, testing, execution and delivery

### Configuration and security

- Reuse existing environment variable names and configuration patterns where possible.
- Keep credentials out of source code and Git.
- Provide a safe `.env.example` with placeholder values only.
- Use Docker service DNS names for container-to-container communication where that is the existing Compose design.
- Do not replace internal service addresses with `localhost` without understanding whether the code runs inside or outside Docker.
- Preserve existing Docker Compose services, ports, volumes and network unless a verified defect requires a change.

### Testing strategy

Add focused tests for:

- API response parsing.
- Missing or malformed `results`.
- String normalization without destroying internal spaces.
- Date parsing and invalid dates.
- Numeric conversion and invalid numeric values.
- Boolean conversion, including `[]`, NULL and unknown values.
- `NHTSAActionNumber` default handling.
- Duplicate key behaviour and conflicting duplicates.
- Fingerprinting and first-run baseline behaviour.
- Multiple quarantine reasons.
- Quality metric calculations.
- Parquet schema and output counts.
- dbt model uniqueness, relationships and not-null rules.
- Failure and retry paths where practical.

Use small representative fixtures based on the actual NHTSA response schema. Do not fabricate production results.

### Working instructions for each implementation step

For every change:

1. State the requirement being implemented.
2. Identify the exact file(s) to inspect or modify.
3. Explain the proposed change in simple language.
4. Provide the complete updated file when code changes are required.
5. List any dependency changes and why they are necessary.
6. Give exact commands to run in the user's existing environment.
7. Explain expected output and how to verify success.
8. State what remains unverified.
9. Do not move to the next phase until the current phase passes its verification checklist.

### Final deliverables

Deliver:

- Complete updated source code in the existing repository.
- Silver valid Parquet outputs and quarantine outputs generated by actual runs.
- Per-run data-quality metrics.
- DuckDB verification queries/results.
- dbt project, Gold models, tests and documentation.
- Prefect workflow and configuration.
- Prometheus/Grafana configuration and dashboards.
- Four Streamlit/Plotly dashboard pages.
- GitHub Actions workflows.
- Updated dependency/configuration examples only where required.
- README with architecture, setup, environment variables, execution commands, troubleshooting and verification steps.
- A final requirement checklist showing implemented, tested, partially implemented and not implemented items.

## B11. Required implementation order

Follow this order; do not skip ahead:

**Step 1 — Repository assessment**
- Inspect the actual codebase and report its structure, working functionality, gaps and planned file changes.

**Step 2 — Complete Silver**
- Implement Bronze reading, record extraction, cleaning, type conversion, validation, duplicate audit, change detection, quarantine, Parquet output and quality metrics.
- Verify all Silver checklist items.

**Step 3 — Complete Gold**
- Configure dbt/DuckDB, build dimensions/fact/aggregates, document grain and metric definitions, and run tests.

**Step 4 — Orchestration and DataOps**
- Add Prefect flow, retries, history, logging and GitHub Actions validation.

**Step 5 — Monitoring**
- Expose real pipeline metrics and build Grafana dashboards.

**Step 6 — Dashboards**
- Build and verify all four Streamlit/Plotly dashboards using Gold and real operational metrics.

**Step 7 — End-to-end validation**
- Demonstrate the full flow:
  1. Prefect triggers ingestion.
  2. Python retrieves source data.
  3. New/modified detection compares against available fingerprints.
  4. Kafka receives messages.
  5. Consumer persists original records in Bronze.
  6. Silver creates cleaned Parquet, quarantine and quality metrics.
  7. dbt builds Gold models.
  8. Data-quality checks determine pipeline success.
  9. Streamlit displays available business data.
  10. Prometheus/Grafana display pipeline health.

## B12. Non-negotiable constraints

- Treat the original project PDF as the source of truth for project scope.
- Use the technologies listed in this prompt and the existing repository.
- Keep the existing 20-record sample dataset unless the user explicitly approves expanding it.
- Never claim the sample represents the full NHTSA dataset.
- Do not describe Kafka simulation as a live NHTSA feed.
- Inspect actual source schemas before writing transformations.
- Preserve Bronze source data.
- Do not silently discard invalid or duplicate records.
- Do not convert unknown booleans to FALSE.
- Do not fabricate new/modified history when no baseline exists.
- Do not double-count campaigns or affected vehicles in Gold.
- Do not add unrelated technologies or unsupported product features.
- Do not rewrite working code or Docker configuration without evidence.
- Do not claim success without running the relevant verification or clearly stating that it remains unverified.
- Explain the work in beginner-friendly language and answer the user's immediate question without unnecessary unrelated changes.

**Start now with Step 1: inspect the existing repository and report the assessment. Do not begin coding until the inspection and file-change plan are presented.**
