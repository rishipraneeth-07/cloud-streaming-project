# Architecture and Data Flow

## Component view

```mermaid
flowchart LR
  CSV[data/sample/orders.csv] --> Batch[PySpark batch]
  Batch --> BatchParquet[Snappy Parquet]
  BatchParquet --> Hot[MinIO hot-data]
  Producer[Python event producer] --> Kafka[Kafka orders topic]
  Kafka --> Stream[Spark Structured Streaming]
  Stream --> StreamParquet[Parquet micro-batches]
  StreamParquet --> Hot
  Stream --> Quarantine[MinIO quarantine prefix]
  Kafka --> Lag[Kafka consumer group offsets]
  Lag --> Exporter[Prometheus exporter]
  Hot --> Conversion[Historical CSV conversion]
  Conversion --> Warm[MinIO warm-data Parquet]
  Hot --> Policy[Age policy and safety checks]
  Policy --> Warm
  Warm --> Policy --> Cold[MinIO cold-data]
  Batch --> PG[(PostgreSQL metadata and pipeline runs)]
  Stream --> PG
  Policy --> PG
  Exporter[Project Prometheus exporter] --> PG
  Exporter --> Hot
  Exporter --> Kafka
  Exporter --> Airflow[Airflow health API]
  Prom[Prometheus] --> Exporter
  Grafana[Grafana] --> Prom
  Grafana --> PG
  Airflow --> Policy
```

## Verified data flow

- **Batch:** CSV input is validated and transformed in Spark. The job derives `line_total`, aggregates completed orders by product, writes Snappy Parquet in a run-specific local directory, verifies MinIO object size, and registers metadata plus pipeline-run state in PostgreSQL.
- **Streaming:** the producer publishes JSON order events to Kafka. Structured Streaming parses and validates each micro-batch, quarantines invalid original values under `quarantine/orders` with deterministic topic/partition/offset keys, derives `line_total`, writes Parquet under an isolated checkpointed output path, and uploads committed batches through `scripts/upload_streaming_to_minio.py`. It commits a real Kafka consumer group offset only after quarantine and valid output persistence succeeds.
- **Historical conversion:** `scripts/convert_historical_minio_csv.py` discovers CSV objects under a configurable MinIO prefix, validates CSV structure, writes Snappy Parquet, compares row count and schema, verifies remote size and SHA-256, and records conversion metadata in PostgreSQL. The source object remains in place.
- **Tiering:** the engine enumerates objects in configured buckets, requires PostgreSQL metadata with a confirmed original creation timestamp, applies the configured age policy, and verifies copied size and SHA-256. The source is removed only after destination and metadata verification.
- **Monitoring:** the exporter reports MinIO inventory and estimated tier costs, PostgreSQL pipeline and migration records, Kafka topic availability and committed consumer lag, and Airflow component health. Prometheus scrapes the exporter; Grafana provisions Prometheus and PostgreSQL data sources and file-backed dashboards.

## Safety boundaries

- Existing fixed batch output directories are retained. New batch results use `run-<pipeline-run-id>` directories.
- Spark streaming uses its checkpoint for recovery. Controlled tests should supply distinct output, checkpoint, and MinIO object-prefix values.
- `config/tiering_rules.json` defaults to `dry_run: true`. Airflow sets `TIERING_DRY_RUN=true` regardless of that file's value.
- Airflow DAG runs are manual. The tiering DAG cannot move objects.
- The Airflow container uses Java 17 and the repository Python 3.12 `.venv` mount for Spark task dependencies; it uses a 2 GiB shared-memory mount for Spark temporary data.
- Objects with absent or unconfirmed metadata are skipped; their creation time is never inferred from migration time.
- The exporter upserts inventory observations. It does not remove objects or metadata.

## Runtime notes

MinIO runs as a separately managed container with its existing bind-mounted data directory. Airflow and the exporter join the shared Compose network so they use service DNS names rather than container IP addresses.
