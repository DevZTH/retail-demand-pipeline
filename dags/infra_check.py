"""Проверяет, что из Airflow доступны PostgreSQL, Kafka и Spark. Запуск "
"вручную."""

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

SCRIPT = "/srv/app/infra_check.py"

with DAG(
    "infra_check",
    schedule=None,
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    tags=["infra"],
):
    for name in ("postgres", "kafka"):
        BashOperator(
            task_id=name, bash_command=f"/opt/venv/bin/python {SCRIPT} {name}"
        )
    BashOperator(
        task_id="spark",
        bash_command=(
            f"/opt/venv/bin/spark-submit --master $SPARK_MASTER "
            f"--executor-memory 1g {SCRIPT} spark"
        ),
    )
