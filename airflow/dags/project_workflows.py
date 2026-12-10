from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator


PROJECT_DIR = "/opt/project"
PYTHONPATH = f"{PROJECT_DIR}/.venv/lib/python3.12/site-packages"
COMMON_DEFAULTS = {
    "owner": "data-pipeline",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "depends_on_past": False,
}


def task_environment(extra=None):
    values = {
        "JAVA_HOME": "/usr/lib/jvm/java-17-openjdk-amd64",
        "PATH": "/home/airflow/.local/bin:/usr/lib/jvm/java-17-openjdk-amd64/bin:/usr/local/bin:/usr/bin:/bin",
        "PYTHONPATH": PYTHONPATH,
        "PYSPARK_PYTHON": "/usr/local/bin/python",
        "PYSPARK_DRIVER_PYTHON": "/usr/local/bin/python",
        "SPARK_LOCAL_DIRS": "/dev/shm/spark-airflow",
        "SPARK_IVY_DIR": "/dev/shm/spark-airflow/ivy",
        "JAVA_TOOL_OPTIONS": "-Djava.io.tmpdir=/tmp",
        "TMPDIR": "/dev/shm",
        "KAFKA_BOOTSTRAP_SERVERS": "project-kafka:29092",
        "MINIO_ENDPOINT": "http://minio:9000",
        "POSTGRES_HOST": "project-postgres",
    }
    values.update(extra or {})
    return values


def python_command(script, args=""):
    return f"cd {PROJECT_DIR} && python {script} {args}".strip()


def verify_health():
    import requests

    for url in (
        "http://minio:9000/minio/health/live",
        "http://project-airflow:8080/health",
    ):
        response = requests.get(url, timeout=10)
        response.raise_for_status()
        print(f"Healthy: {url} ({response.status_code})")


with DAG(
    dag_id="cloud_batch_processing",
    description="Run the existing Spark batch application and publish verified Parquet outputs",
    start_date=datetime(2026, 10, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    default_args={**COMMON_DEFAULTS, "execution_timeout": timedelta(minutes=20)},
    max_active_runs=1,
    tags=["spark", "batch", "minio", "postgres"],
) as batch_dag:
    batch = BashOperator(
        task_id="spark_batch_orders",
        bash_command=python_command("src/batch/process_orders.py"),
        env=task_environment(),
        append_env=True,
        execution_timeout=timedelta(minutes=20),
    )
    health = PythonOperator(task_id="verify_services", python_callable=verify_health)
    health >> batch


with DAG(
    dag_id="cloud_streaming_controlled_run",
    description="Run Spark Structured Streaming against new Kafka events with isolated output and checkpoint paths",
    start_date=datetime(2026, 10, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    default_args={**COMMON_DEFAULTS, "retries": 0, "execution_timeout": timedelta(minutes=3)},
    max_active_runs=1,
    tags=["spark", "streaming", "kafka", "minio"],
) as streaming_dag:
    streaming = BashOperator(
        task_id="spark_stream_orders_until_one_record",
        bash_command=python_command("src/streaming/spark_streaming.py"),
        env=task_environment({
            "STREAMING_STARTING_OFFSETS": "latest",
            "STREAMING_STOP_AFTER_RECORDS": "1",
            "STREAMING_RUN_SECONDS": "90",
            "STREAMING_OUTPUT_PATH": f"{PROJECT_DIR}/data/airflow-streaming/{{{{ run_id }}}}",
            "STREAMING_CHECKPOINT_PATH": f"{PROJECT_DIR}/data/airflow-checkpoints/{{{{ run_id }}}}",
            "STREAMING_OBJECT_PREFIX": "streaming/airflow/{{ ts_nodash }}",
            "KAFKA_CONSUMER_GROUP": "orders-structured-streaming",
        }),
        append_env=True,
        execution_timeout=timedelta(minutes=3),
    )


with DAG(
    dag_id="cloud_historical_conversion",
    description="Convert eligible historical MinIO CSV objects to verified Snappy Parquet while retaining sources",
    start_date=datetime(2026, 10, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    default_args={**COMMON_DEFAULTS, "execution_timeout": timedelta(minutes=30)},
    max_active_runs=1,
    tags=["spark", "historical-conversion", "minio", "postgres"],
) as conversion_dag:
    convert = BashOperator(
        task_id="convert_historical_minio_csv",
        bash_command=python_command("scripts/convert_historical_minio_csv.py", "--apply"),
        env=task_environment(),
        append_env=True,
        execution_timeout=timedelta(minutes=30),
    )


with DAG(
    dag_id="cloud_storage_tiering",
    description="Initialize object metadata in preview mode and run a non-destructive storage-tiering preview",
    start_date=datetime(2026, 10, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    default_args={**COMMON_DEFAULTS, "execution_timeout": timedelta(minutes=15)},
    max_active_runs=1,
    tags=["minio", "storage-tiering", "postgres"],
) as tiering_dag:
    initialize_metadata = BashOperator(
        task_id="preview_object_metadata_initialization",
        bash_command=python_command("scripts/initialize_object_metadata.py"),
        env=task_environment(),
        append_env=True,
    )
    preview_tiering = BashOperator(
        task_id="preview_tiering",
        bash_command=python_command("scripts/run_tiering_with_tracking.py"),
        env=task_environment({"TIERING_DRY_RUN": "true"}),
        append_env=True,
    )
    initialize_metadata >> preview_tiering
