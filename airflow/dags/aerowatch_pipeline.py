from datetime import datetime, timezone, timedelta
import os

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator


SPARK = (
    "PYTHONPATH=/home/airflow/spark-python "
    "/opt/spark/bin/spark-submit "
    "--master 'local[2]' "
    "--packages io.delta:delta-spark_2.12:3.2.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 "
    "--conf spark.jars.ivy=/tmp/.ivy2 "
    "--conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension "
    "--conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog"
)

with DAG(
    dag_id="aerowatch_lakehouse",
    schedule=os.getenv("AEROWATCH_DAG_SCHEDULE") or None,
    start_date=datetime(2026, 12, 5, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=30)},
    params={"jour_export": Param(None, type=["null", "string"], format="date")},
) as dag:
    scripts = [
        "load_reference_weather",
        "build_opensky_history_silver",
        "build_opensky_stream_silver",
        "build_opensky_silver",
        "validate_opensky_silver",
        "build_enriched_silver",
        "validate_enriched_silver",
        "build_opensky_gold",
        "build_opensky_gold_zones",
        "build_opensky_trajectory_segments",
        "train_opensky_kmeans",
        "build_dimensional_gold",
        "build_analytics_cube",
        "build_historical_motion_features",
        "train_historical_motion_kmeans",
    ]

    history = BashOperator(
        task_id="ensure_history_bronze",
        bash_command=f"{SPARK} /app/ingestion/batch/ensure_history_bronze.py",
        cwd="/app",
    )
    taches = [
        BashOperator(
            task_id=script,
            bash_command=f"{SPARK} /app/lakehouse/{script}.py",
            cwd="/app",
        )
        for script in scripts
    ]

    export = BashOperator(
        task_id="export_dashboard",
        bash_command=f'{SPARK} /app/lakehouse/export_dashboard.py "$JOUR_EXPORT"',
        env={
            "JOUR_EXPORT": (
                "{{ params.jour_export or dag_run.start_date.strftime('%Y-%m-%d') }}"
            ),
        },
        append_env=True,
        cwd="/app",
    )

    taches.insert(0, history)
    taches.append(export)
    taches.append(BashOperator(task_id="export_metadata_catalog", bash_command=f"{SPARK} /app/lakehouse/export_metadata_catalog.py", cwd="/app"))
    for precedente, suivante in zip(taches, taches[1:]):
        precedente >> suivante

    # Documentation is a separate branch after the existing Silver validations.
    docs = BashOperator(task_id="build_gx_data_docs",
                        bash_command=f"{SPARK} /app/lakehouse/build_gx_data_docs.py",
                        cwd="/app", trigger_rule="all_done")
    dag.get_task("validate_enriched_silver") >> docs

