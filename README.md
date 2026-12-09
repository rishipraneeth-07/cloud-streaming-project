# Cloud-Native Batch and Streaming Data Pipeline with Cost-Optimized Storage Tiering

A local, containerized data platform demonstrating batch processing, event streaming, object storage, lifecycle tiering, metadata tracking, orchestration, and observability.

## Architecture

```text
                         BATCH
data/sample/orders.csv -> PySpark -> Parquet ------------------+
                                                               |
                         STREAMING                            v
Python producer -> Kafka topic `orders` -> Spark Structured Streaming
                                                               |
                                                               v
                                                     MinIO `hot-data`
                                                               |
                                           +-------------------+------------------+
                                           |                                      |
                                           v                                      v
                                      PostgreSQL                         Prometheus exporter
                                  metadata / run history                         |
                                           |                                     v
                                           v                                  Grafana
                                      Airflow DAG                         dashboards / cost

MinIO tiering policy: hot-data -> warm-data -> cold-data
Migration safety: copy -> size check -> SHA-256 check -> metadata update -> source deletion
```

## Components

- **Apache Kafka:** receives order events.
- **Apache Spark / PySpark:** batch transformations and Structured Streaming.
- **MinIO:** S3-compatible object storage with hot, warm, and cold buckets.
- **PostgreSQL:** object metadata, migration history, inventory, optimization history, and pipeline runs.
- **Apache Airflow:** manual batch, controlled streaming, historical conversion, and tiering-preview DAGs.
- **Prometheus:** scrapes service and pipeline metrics.
- **Grafana:** operational dashboard and estimated storage-cost views.



## 2. Environment setup

From the repository root:


Set unique local passwords. The MinIO credentials in `.env` must match the MinIO server credentials. Do not commit `.env`.

Create and activate the Python environment:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
pip install -r requirements.txt
```

The project uses `kafka-python-ng==2.2.3` for producer and exporter clients. Do not install `kafka-python` into the same environment: both distributions install the same `kafka` import package. A clean virtual environment avoids that namespace collision.

Check Java and Docker:

```bash
java -version
docker --version
docker compose version
```

## 3. Start infrastructure

Start Kafka and PostgreSQL from the repository root:

```bash
docker compose -f docker-compose.kafka.yml up -d
docker compose -f docker-compose.postgres.yml up -d
```

If MinIO is not already running, start it using the credentials from `.env`:

```bash
set -a
source .env
set +a

docker run -d --name minio --restart unless-stopped \
  -p 9000:9000 -p 9001:9001 \
  -e MINIO_ROOT_USER="$MINIO_ACCESS_KEY" \
  -e MINIO_ROOT_PASSWORD="$MINIO_SECRET_KEY" \
  -v minio_data:/data \
  minio/minio:latest server /data --console-address ":9001"
```

If a MinIO container named `minio` already exists, do not run the `docker run` command again.

Connect MinIO to the Compose network so Airflow and the monitoring exporter can reach it by the hostname `minio`:

```bash
docker network connect cloud-streaming-project_default minio
```

If Docker reports that MinIO is already connected to this network, continue.

Create the three storage buckets:

```bash
source .venv/bin/activate
python scripts/setup_tier_buckets.py
```

Initialize the PostgreSQL schema:

```bash
docker exec -i project-postgres sh -c \
  'PGPASSWORD="$POSTGRES_PASSWORD" psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"' \
  < sql/schema.sql

docker exec -i project-postgres sh -c \
  'PGPASSWORD="$POSTGRES_PASSWORD" psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"' \
  < sql/001_object_inventory.sql

docker exec -i project-postgres sh -c \
  'PGPASSWORD="$POSTGRES_PASSWORD" psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"' \
  < sql/002_historical_conversion.sql
```

The container receives `POSTGRES_*` variables from Compose. If your shell command does not see them, load `.env` first:

```bash
set -a; source .env; set +a
```

## 4. Batch pipeline

Run CSV -> Spark -> Parquet -> MinIO -> PostgreSQL metadata:

```bash
source .venv/bin/activate
set -a; source .env; set +a
python -m src.batch.process_orders
```

The job validates rows, creates `line_total`, writes Snappy-compressed order and product-summary Parquet datasets, uploads them under unique run-specific keys in `hot-data`, verifies object sizes, and registers trusted pipeline-creation timestamps. Local outputs are stored under run-specific directories so a later run does not overwrite existing results.

Local Parquet output:
- `data/processed/orders/run-<pipeline-run-id>/`
- `data/processed/product_summary/run-<pipeline-run-id>/`

## 5. Streaming pipeline

Create the Kafka topic (if it does not already exist):

```bash
docker exec project-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic orders --partitions 1 --replication-factor 1
```











