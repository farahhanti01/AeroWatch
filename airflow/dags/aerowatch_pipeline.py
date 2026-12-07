from datetime import datetime, timezone
import os

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator


SPARK = (
    "PYTHONPATH=/home/airflow/spark-python "
    "/opt/spark/bin/spark-submit "
    "--master 'local[2]' "
    "--packages io.delta:delta-spark_2.12:3.2.0 "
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
    params={"jour_export": Param(None, type=["null", "string"], format="date")},
) as dag:
    scripts = [
        "build_opensky_history_silver",
        "build_opensky_stream_silver",
        "build_opensky_silver",
        "validate_opensky_silver",
        "build_opensky_gold",
        "build_opensky_gold_zones",
        "build_opensky_trajectory_segments",
        "train_opensky_kmeans",
    ]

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

    taches.append(export)
    for precedente, suivante in zip(taches, taches[1:]):
        precedente >> suivante
