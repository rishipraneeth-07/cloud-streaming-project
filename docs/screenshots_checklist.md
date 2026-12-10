# Final Demo Screenshots

Captured on 2026-11-10 from the running services or report pages built from verified command/database/object outputs. The report includes all 16 final images with figure captions. Files are under `docs/screenshots/final-demo/`.

- `01-docker-services.jpg` — running project containers.
- `02-airflow-dags.jpg` — Airflow DAG overview.
- `03-airflow-batch-run.jpg` — successful batch workflow.
- `04-airflow-streaming-run.jpg` — successful streaming workflow.
- `05-minio-hot-bucket.jpg`, `06-minio-warm-bucket.jpg`, `07-minio-cold-bucket.jpg` — MinIO storage tiers.
- `08-grafana-dashboard.jpg` — project monitoring dashboard.
- `09-prometheus-targets.jpg` — Prometheus targets.
- `10-kafka-topic-offsets.jpg` — orders topic and committed offset view.
- `10-streaming-validation.jpg` — valid output and invalid-event quarantine evidence cross-checked against live state.
- `11-storage-migration-integrity.jpg` — isolated fixture checks for both tier transitions.
- `12-spark-batch-output.jpg` — final Spark batch output.
- `13-historical-conversion-output.jpg` — conversion idempotency rerun output.
- `14-postgresql-metadata.jpg` — PostgreSQL metadata view.
- `15-minio-hot-parquet-objects.jpg` — run-scoped batch Parquet objects in the hot bucket.

The migration demonstration uses isolated fixtures with synthetic age metadata; no production timestamp or source object was altered.
