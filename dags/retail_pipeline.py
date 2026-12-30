"""Ночной расчёт: генератор -> Kafka -> PostgreSQL -> прогноз -> публикация.

Код проекта лежит в /srv/app (монтируется в контейнеры Airflow и API),
запускается через /opt/venv/bin/python. Выгрузки — в /srv/exports.
"""

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

PY = "/opt/venv/bin/python"
APP = "/srv/app"
EXPORTS = "/srv/exports"
RUN_ENV = {"ETL_RUN_ID": "{{ run_id }}"}

with DAG(
    "retail_pipeline",
    schedule=None,
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    tags=["retail"],
    params={
        "seed": 42,
        "end_date": "2025-06-30",
        "stores": 10,
        "skus": 100,
    },
) as dag:
    init = BashOperator(
        task_id="init_schema", bash_command=f"{PY} {APP}/pipeline.py init"
    )
    generate = BashOperator(
        task_id="generate",
        env={
            "SEED": "{{ params.seed }}",
            "END_DATE": "{{ params.end_date }}",
            "STORES": "{{ params.stores }}",
            "SKUS": "{{ params.skus }}",
        },
        append_env=True,
        bash_command=(
            f'{PY} {APP}/generator.py --seed "$SEED" --end-date "$END_DATE" '
            f'--stores "$STORES" --skus "$SKUS" --out {EXPORTS}'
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
        task_id="validate",
        env=RUN_ENV,
        append_env=True,
        bash_command=f'{PY} {APP}/pipeline.py validate --run-id "$ETL_RUN_ID"',
    )
    compute = BashOperator(
        task_id="compute",
        env={**RUN_ENV, "BUSINESS_DATE": "{{ macros.ds_add(params.end_date, 1) }}"},
        append_env=True,
        bash_command=(
            f'{PY} {APP}/pipeline.py compute --run-id "$ETL_RUN_ID" '
            '--business-date "$BUSINESS_DATE"'
        ),
    )
    publish = BashOperator(
        task_id="publish",
        env=RUN_ENV,
        append_env=True,
        bash_command=f'{PY} {APP}/pipeline.py publish --run-id "$ETL_RUN_ID"',
    )

    init >> generate >> produce >> consume >> load >> validate >> compute >> publish
