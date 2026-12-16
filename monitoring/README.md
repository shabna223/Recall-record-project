# Pipeline Monitoring

The metrics API reads actual MinIO, Kafka, and DuckDB state.

Start the infrastructure and monitoring services:

```powershell
docker compose up -d postgres kafka minio minio-init kafka-ui
docker compose up -d --build metrics-api prometheus grafana
```

Endpoints:

- Metrics API health: http://localhost:9091/health
- JSON status: http://localhost:9091/status
- Prometheus metrics: http://localhost:9091/metrics
- Prometheus UI: http://localhost:9090
- Grafana: http://localhost:3000

Grafana default credentials can be changed through `GRAFANA_ADMIN_USER`
and `GRAFANA_ADMIN_PASSWORD`; their development defaults are `admin`.
