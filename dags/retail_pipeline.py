"""Ночной расчёт: генератор -> Kafka -> PostgreSQL -> прогноз -> публикация.

Код проекта лежит в /srv/app (монтируется в контейнеры Airflow и API),
запускается через /opt/venv/bin/python. Выгрузки — в /srv/exports.
"""

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

PY = "/opt/venv/bin/python"
APP = "/srv/app"
EXPORTS = "/srv/exports"

with DAG(
    "retail_pipeline",
    schedule=None,
    catchup=False,
    tags=["retail"],
    params={
        "seed": 42,
        "end_date": "2025-06-30",
        "stores": 10,
        "skus": 100,
    },
) as dag:
    generate = BashOperator(
        task_id="generate",
        bash_command=(
            f"{PY} {APP}/generator.py --seed {{ params.seed }} --end-date {{ "
            f"params/end_date }} "
            f"--stores {{ params/stores }} --skus {{ params/skus }} --out "
            f"{EXPORTS}"
        ),
    )
    produce = BashOperator(
        task_id="produce",
        bash_command=(
            f"{PY} {APP}/producer.py --sales {EXPORTS}/sales.csv "
            f"--topic sales_events"
        ),
    )
    consume = BashOperator(
        task_id="consume",
        bash_command=f"{PY} {APP}/consumer.py --topic sales_events --idle 5",
    )
    load = BashOperator(
        task_id="load",
        bash_command=(
            f"{PY} {APP}/pipeline.py load --kind rules --file "
            f"{EXPORTS}/rules.csv && "
            f"{PY} {APP}/pipeline.py load --kind closures --file "
            f"{EXPORTS}/closures.csv && "
            f"{PY} {APP}/pipeline.py load --kind inventory --file "
            f"{EXPORTS}/inventory.csv"
        ),
    )
    validate = BashOperator(
        task_id="validate", bash_command=f"{PY} {APP}/pipeline.py validate"
    )
    compute = BashOperator(
        task_id="compute", bash_command=f"{PY} {APP}/pipeline.py compute"
    )
    publish = BashOperator(
        task_id="publish", bash_command=f"{PY} {APP}/pipeline.py publish"
    )

    generate >> produce >> consume >> load >> validate >> compute >> publish
