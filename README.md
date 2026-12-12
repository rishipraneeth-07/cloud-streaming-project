# Cloud-Native Batch + Streaming Data Pipeline with Cost-Optimized Storage Tiering

A cloud-native data engineering platform that integrates batch processing, real-time streaming, automated storage tiering, and infrastructure monitoring using open-source technologies.

The project demonstrates how large-scale data can be ingested, processed, stored, monitored, and migrated across different storage tiers based on storage lifecycle requirements.

---

## 1. Project Overview

Modern data platforms handle large volumes of both historical and continuously generated data. Storing all data in high-performance storage increases infrastructure costs, while moving data without proper validation can compromise data integrity.

This project addresses these challenges by implementing a unified batch and streaming data pipeline with automated storage management.

The platform combines Apache Kafka, Apache Spark, Apache Airflow, PostgreSQL, and MinIO to process and manage data through different stages of its lifecycle.

### Key Objectives

- Build a containerized batch and streaming data processing platform.
- Process historical datasets using Apache Spark.
- Ingest and process real-time events using Apache Kafka and Spark Structured Streaming.
- Store processed datasets in MinIO object storage.
- Implement automated Hot-to-Warm-to-Cold storage tiering.
- Convert historical CSV datasets into compressed Parquet format.
- Orchestrate workflows using Apache Airflow.
- Monitor pipeline performance and storage operations using Prometheus and Grafana.
- Maintain data integrity during storage migration.

---

## 2. System Architecture

The platform follows a modular architecture consisting of data ingestion, processing, storage, orchestration, and monitoring components.

### Architecture Diagram

![System Architecture](submission/diagrams/01-system-architecture.png)

### Main Components

| Component | Responsibility |
|---|---|
| Apache Kafka | Real-time event ingestion |
| Apache Spark | Batch and streaming data processing |
| Apache Airflow | Workflow orchestration and scheduling |
| PostgreSQL | Relational metadata and workflow-related storage |
| MinIO | S3-compatible object storage |
| Prometheus | Metrics collection |
| Grafana | Monitoring dashboards and visualization |
| Docker | Containerization and service deployment |

---

## 3. Technology Stack

| Technology | Purpose |
|---|---|
| Python 3.12 | Data engineering scripts and services |
| Java 21 | JVM environment |
| Apache Kafka | Distributed event streaming |
| Apache Spark 4.2 | Batch and streaming processing |
| Apache Airflow | Workflow orchestration |
| PostgreSQL | Relational database |
| MinIO | Object storage |
| Parquet | Columnar data storage |
| Snappy | Data compression |
| Prometheus | Metrics collection |
| Grafana | Monitoring and visualization |
| Docker | Containerization |
| Docker Compose | Multi-container management |
| Pytest | Automated testing |
| Git | Version control |

---

## 4. Core Features

### 4.1 Batch Data Processing

The batch processing component handles historical and periodically collected datasets.

**Workflow:**

1. Read input CSV datasets.
2. Load the data into Apache Spark.
3. Validate the input schema and records.
4. Perform data transformations.
5. Calculate derived fields such as transaction line totals.
6. Generate aggregated datasets.
7. Convert processed datasets into Parquet format.
8. Upload the output files to MinIO.

**Example transformations:**

- Input data validation.
- Schema handling.
- Transaction-level calculations.
- Product-level aggregations.
- CSV-to-Parquet conversion.

The initial sample dataset contains order information, including order ID, product, quantity, unit price, and order status.

### 4.2 Real-Time Streaming Pipeline

The streaming component processes continuously generated events.

**Workflow:**

1. Generate sample events using a Kafka producer.
2. Publish events to Kafka topics.
3. Consume events using Spark Structured Streaming.
4. Process and transform incoming records.
5. Handle invalid records through a quarantine mechanism.
6. Persist processed streaming output.
7. Upload streaming data to MinIO.

**Key capabilities:**

- Kafka-based event ingestion.
- Spark Structured Streaming.
- Continuous data processing.
- Streaming checkpoint management.
- Invalid record isolation.
- MinIO integration.

### 4.3 Cost-Optimized Storage Tiering

The storage tiering engine manages the lifecycle of stored objects.

The platform organizes object storage into three logical tiers.

| Storage Tier | Purpose |
|---|---|
| HOT | Frequently accessed and recently processed data |
| WARM | Less frequently accessed historical data |
| COLD | Long-term archival data |

**Storage lifecycle:**

HOT → WARM → COLD

The tiering engine supports:

- Object metadata management.
- Storage tier identification.
- Historical data migration.
- Object verification.
- Migration integrity checks.
- Removal of source objects after successful migration.
- CSV-to-Parquet historical conversion.

The migration process verifies the destination object before removing the source object, helping prevent data loss.

MinIO provides the underlying S3-compatible object storage, while the tiering engine implements the logical storage lifecycle.

### 4.4 Historical Data Conversion

Historical CSV files can consume unnecessary storage space and are less efficient for analytical workloads.

The historical conversion component converts CSV datasets into compressed Parquet files.

**Conversion workflow:**

1. Identify historical CSV objects.
2. Read the source data.
3. Convert records into Parquet format.
4. Apply Snappy compression.
5. Upload the converted objects.
6. Verify the converted data.
7. Update the corresponding metadata and storage records.

This improves analytical read efficiency and helps optimize storage utilization.

### 4.5 Workflow Orchestration with Apache Airflow

Apache Airflow manages the execution and scheduling of data engineering workflows.

It provides a centralized mechanism for coordinating different pipeline operations.

**Responsibilities:**

- Schedule batch processing workflows.
- Coordinate historical data conversion.
- Trigger storage tiering operations.
- Manage workflow dependencies.
- Track execution status.
- Support workflow monitoring and troubleshooting.

Airflow workflows are maintained in the `airflow/dags/` directory.

### 4.6 Monitoring and Observability

The monitoring subsystem provides visibility into pipeline operations.

**Prometheus**

- Collects application and infrastructure metrics.
- Scrapes configured monitoring endpoints.
- Evaluates alerting rules.

**Grafana**

- Visualizes pipeline metrics.
- Displays storage and processing information.
- Provides monitoring dashboards.
- Helps identify operational issues.

The project also includes a custom metrics exporter.

Monitoring helps observe the health of the data pipeline and its underlying services.

---

## 5. Project Workflows

### Batch Processing Workflow

![Batch Workflow](submission/diagrams/02-batch-workflow.png)

### Streaming Workflow

![Streaming Workflow](submission/diagrams/03-streaming-workflow.png)

### Storage Tiering Workflow

![Storage Tiering](submission/diagrams/04-storage-tiering.png)

### Monitoring Workflow

![Monitoring Architecture](submission/diagrams/05-monitoring.png)

---

## 6. Repository Structure

```text
cloud-streaming-project/
│
├── airflow/
│   ├── dags/
│   │   └── project_workflows.py
│   └── Dockerfile
│
├── config/
│   └── object_metadata.json
│
├── data/
│   ├── sample/
│   ├── processed/
│   ├── airflow-checkpoints/
│   └── airflow-streaming/
│
├── docs/
│   ├── screenshots/
│   └── diagrams/
│
├── monitoring/
│   ├── exporter/
│   │   └── exporter.py
│   ├── grafana/
│   │   └── dashboards/
│   │       └── cloud-pipeline-final.json
│   └── prometheus/
│       ├── prometheus.yml
│       └── alerts.yml
│
├── scripts/
│   ├── test_minio.py
│   ├── upload_streaming_to_minio.py
│   └── convert_historical_minio_csv.py
│
├── sql/
│   └── 002_historical_conversion.sql
│
├── src/
│   ├── batch/
│   │   └── process_orders.py
│   │
│   ├── streaming/
│   │   ├── producer.py
│   │   ├── spark_streaming.py
│   │   └── quarantine.py
│   │
│   ├── tiering/
│   │   └── engine.py
│   │
│   └── common/
│
├── tests/
│   ├── test_batch_processing.py
│   ├── test_historical_conversion.py
│   ├── test_streaming_quarantine.py
│   └── test_streaming_uploader.py
│
├── submission/
│   ├── diagrams/
│   ├── report.html
│   ├── S-RISHI-PRANEETH-REDDY_PS-01.pdf
│   └── S-RISHI-PRANEETH-REDDY_PS-01_PROJECT-FILES.zip
│
├── .env.example
├── .gitignore
├── docker-compose.airflow.yml
├── docker-compose.kafka.yml
├── docker-compose.monitoring.yml
├── README.md
└── requirements.txt
```

---

## 7. Prerequisites

Ensure the following tools are installed:

- Ubuntu/Linux environment.
- Git.
- Docker Engine.
- Docker Compose.
- Python 3.12.
- Java 21.
- Apache Spark-compatible Python environment.

The application services are designed to run in containers to simplify environment configuration and deployment.

---

## 8. Installation and Setup

### Step 1: Clone the Repository

```bash
git clone https://github.com/rishipraneeth-07/cloud-streaming-project.git

cd cloud-streaming-project
```

### Step 2: Configure Environment Variables

Create a local environment file:

```bash
cp .env.example .env
```

Update the environment variables according to your local configuration.

The configuration includes credentials and connection details required by MinIO and other services.

Do not commit the actual `.env` file or production credentials.

### Step 3: Configure Python Environment

Create and activate a virtual environment:

```bash
python3 -m venv .venv

source .venv/bin/activate
```

Install dependencies:

```bash
pip install -r requirements.txt
```

### Step 4: Start Infrastructure

Start the Docker Compose services using the corresponding configuration files.

For example:

```bash
docker compose -f docker-compose.kafka.yml up -d
```

```bash
docker compose -f docker-compose.airflow.yml up -d
```

```bash
docker compose -f docker-compose.monitoring.yml up -d
```

Ensure that the required external Docker network and dependent services are available before starting Airflow.

Check running containers:

```bash
docker ps
```

### Step 5: Verify MinIO

MinIO provides the object storage layer.

Open the MinIO console:

```text
http://localhost:9001
```

The S3-compatible API endpoint is:

```text
http://localhost:9000
```

Configure the required buckets:

- hot-data
- warm-data
- cold-data

Use the configured credentials from your environment file.

### Step 6: Execute Batch Processing

Run the batch processing script:

```bash
python src/batch/process_orders.py
```

The script validates and processes the input dataset and generates analytical output in Parquet format.

### Step 7: Execute Streaming Pipeline

Start the Kafka producer:

```bash
python src/streaming/producer.py
```

Run the Spark streaming application in a separate terminal:

```bash
python src/streaming/spark_streaming.py
```

Ensure Kafka is running and the configured topics and bootstrap server are available.

### Step 8: Run Storage Tiering

Execute the storage tiering engine:

```bash
python src/tiering/engine.py
```

Verify the object migration and corresponding metadata updates.

Use the configured dry-run option where supported before executing actual migrations.

### Step 9: Access Airflow

Open the Airflow interface:

```text
http://localhost:8080
```

Use the configured Airflow credentials to access and manage workflows.

### Step 10: Access Monitoring Dashboards

Prometheus:

```text
http://localhost:9090
```

Grafana:

```text
http://localhost:3000
```

Load the project dashboard and verify the configured metrics and alert rules.

---

## 9. Testing

The project includes automated tests for important data processing and storage components.

Run the test suite using:

```bash
pytest -v
```

Run individual test modules:

```bash
pytest tests/test_batch_processing.py -v

pytest tests/test_historical_conversion.py -v

pytest tests/test_streaming_quarantine.py -v

pytest tests/test_streaming_uploader.py -v
```

Testing covers:

- Batch data processing.
- Data validation and transformations.
- Historical data conversion.
- Streaming record quarantine.
- Streaming data upload.
- Storage-related operations.

---

## 10. Data Storage Design

The platform uses MinIO as its object storage backend.

Objects are organized according to their processing stage and storage lifecycle.

Example logical organization:

```text
hot-data/
    batch/
    streaming/

warm-data/
    batch/
    streaming/

cold-data/
    historical/
```

The actual object prefixes depend on the configured migration and upload workflows.

### Why Parquet?

Parquet is a columnar storage format designed for analytical workloads.

Advantages include:

- Efficient column-based reads.
- Improved analytical query performance.
- Compression support.
- Reduced storage consumption.
- Better compatibility with distributed data processing frameworks.

Snappy compression is used for the converted datasets.

---

## 11. Monitoring and Observability

The monitoring subsystem provides a centralized view of pipeline operations.

![Monitoring Dashboard](submission/diagrams/05-monitoring.png)

The monitoring architecture consists of:

1. Application-level metrics exporter.
2. Prometheus metrics collection.
3. Configured alerting rules.
4. Grafana dashboards.

This provides visibility into service availability, processing operations, and storage-related metrics.

---

## 12. Security and Configuration

The project follows basic configuration and deployment security practices:

- Environment variables are used for sensitive configuration.
- `.env` is excluded from version control.
- `.env.example` provides a configuration template.
- Services communicate through Docker networks.
- Object storage access requires configured credentials.
- Containerized services provide isolated runtime environments.

For production deployment, credentials should be managed through a dedicated secrets-management solution.

---

## 13. Current Implementation and Limitations

The project implements the primary batch processing, streaming ingestion, storage management, orchestration, and monitoring components.

Some operational aspects may require additional production hardening, including:

- Production-scale cold storage migration and validation.
- Advanced failure recovery and retry policies.
- Distributed deployment and horizontal scaling.
- Authentication and authorization hardening.
- Production-grade alerting and incident management.

The three storage tiers are logical tiers implemented using MinIO buckets; they do not represent separate physical cloud storage classes.

---

## 14. Future Enhancements

Potential improvements include:

- Integration with cloud object storage lifecycle policies.
- Advanced data retention and archival policies.
- Dynamic storage tier selection based on access frequency.
- Distributed Spark deployment.
- Kafka consumer scaling.
- Enhanced pipeline failure recovery.
- Advanced data quality validation.
- Additional performance and cost metrics.
- Infrastructure deployment on AWS or another cloud platform.

---

## 15. Project Information

**Project Title:** Cloud-Native Batch + Streaming Data Pipeline with Cost-Optimized Storage Tiering

**Problem Statement ID:** SWFW_5S_01

**Repository:** [cloud-streaming-project](https://github.com/rishipraneeth-07/cloud-streaming-project)

**Developer:** S Rishi Praneeth Reddy

**Institution:** IIIT Nagpur

---

## 16. Conclusion

This project demonstrates the design and implementation of a unified data engineering platform that combines batch processing, real-time streaming, object storage, workflow orchestration, and monitoring.

By integrating Apache Kafka, Apache Spark, Apache Airflow, PostgreSQL, and MinIO, the platform provides a modular foundation for processing and managing data throughout its lifecycle.

The storage tiering mechanism, historical data conversion, and monitoring infrastructure demonstrate practical approaches to improving storage efficiency, maintaining data integrity, and observing distributed data processing workflows.

The project serves as a foundation for building scalable, maintainable, and cost-conscious data engineering systems.
