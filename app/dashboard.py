"""Панель оператора и доступ к двум DAG через публичный API Airflow."""

import json
import os
from datetime import date
from pathlib import Path
from typing import Annotated, Literal
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, Request, build_opener
from uuid import uuid4

import psycopg
from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from psycopg.errors import UndefinedTable
from psycopg.rows import dict_row
from pydantic import BaseModel, SecretStr

router = APIRouter()
STATIC_DIR = Path(__file__).with_name("dashboard_assets")
DagId = Literal["retail_pipeline", "infra_check"]
AirflowToken = Annotated[HTTPAuthorizationCredentials, Depends(HTTPBearer())]

OVERVIEW_SQL = """
WITH selected AS (
    SELECT COALESCE(
        %s::date,
        (SELECT max(business_date) FROM runs),
        (SELECT max(business_date) + 1 FROM day_closures)
    ) AS business_date
), active AS (
    SELECT r.store_id, count(*) AS published_positions,
           count(*) FILTER (WHERE r.status = 'ok') AS actionable_positions,
           max(x.finished_at) AS published_at
    FROM replenishment r
    JOIN runs x USING (run_id)
    JOIN selected s ON r.business_date = s.business_date
    WHERE r.active
    GROUP BY r.store_id
), stores AS (
    SELECT store_id, count(*) AS expected_positions
    FROM product_rules
    GROUP BY store_id
), coverage AS (
    SELECT COALESCE(p.store_id, a.store_id) AS store_id,
           COALESCE(p.expected_positions, 0) AS expected_positions,
           COALESCE(a.published_positions, 0) AS published_positions,
           COALESCE(a.actionable_positions, 0) AS actionable_positions,
           a.published_at, COALESCE(d.status, 'unconfirmed') AS input_status,
           d.unique_events, d.expected AS expected_events
    FROM stores p FULL JOIN active a USING (store_id)
    CROSS JOIN selected s
    LEFT JOIN day_status d
      ON d.store_id = COALESCE(p.store_id, a.store_id)
     AND d.business_date = s.business_date - 1
)
SELECT s.business_date,
       (SELECT max(published_at) FROM coverage) AS published_at,
       COALESCE(
           (SELECT jsonb_agg(to_jsonb(c) ORDER BY c.store_id) FROM coverage c),
           '[]'::jsonb
       ) AS stores
FROM selected s
"""


class AirflowLogin(BaseModel):
    username: str
    password: SecretStr


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def airflow_request(path, *, token=None, body=None):
    base_url = os.environ.get("AIRFLOW_API_URL", "http://localhost:8080")
    headers = {"Accept": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if body is not None:
        headers["Content-Type"] = "application/json"
    request = Request(
        f"{base_url.rstrip('/')}{path}",
        data=json.dumps(body).encode() if body is not None else None,
        headers=headers,
    )
    try:
        with build_opener(NoRedirect).open(request, timeout=4) as response:
            return json.load(response)
    except HTTPError as error:
        with error:
            detail = {
                401: "Airflow отклонил вход. Проверьте данные или войдите снова.",
                403: "У этой учётной записи нет прав на операцию.",
                404: "Airflow пока не видит этот DAG. Проверьте обработчик DAG.",
                409: "Airflow отклонил запуск из-за конфликта.",
            }.get(error.code)
        if detail:
            raise HTTPException(error.code, detail) from error
        raise HTTPException(502, "Airflow отклонил запрос.") from error
    except (URLError, TimeoutError, ValueError) as error:
        raise HTTPException(502, "Не удалось получить ответ от Airflow.") from error


@router.get("/", include_in_schema=False)
def index():
    return RedirectResponse("/dashboard")


@router.get("/dashboard", include_in_schema=False)
def dashboard():
    return FileResponse(STATIC_DIR / "index.html")


@router.get("/dashboard/airflow", include_in_schema=False)
def airflow_ui():
    return RedirectResponse(os.environ.get("AIRFLOW_UI_URL", "http://localhost:8080"))


@router.get("/dashboard/spark", include_in_schema=False)
def spark_ui():
    return RedirectResponse(os.environ.get("SPARK_UI_URL", "http://localhost:8081"))


@router.get("/ops/overview")
def overview(business_date: date | None = None):
    try:
        with psycopg.connect(connect_timeout=3, row_factory=dict_row) as conn:
            snapshot = conn.execute(OVERVIEW_SQL, (business_date,)).fetchone()
    except UndefinedTable:
        return {"initialized": False, "business_date": business_date, "stores": []}
    except psycopg.OperationalError as error:
        raise HTTPException(503, "PostgreSQL недоступен.") from error
    return {"initialized": True, **snapshot}


@router.post("/ops/airflow/session")
def airflow_session(login: AirflowLogin):
    result = airflow_request(
        "/auth/token",
        body={"username": login.username, "password": login.password.get_secret_value()},
    )
    token = result.get("access_token")
    if not isinstance(token, str) or not token:
        raise HTTPException(502, "Airflow не вернул токен.")
    return JSONResponse({"access_token": token}, headers={"Cache-Control": "no-store"})


def run_summary(run):
    return {
        name: run.get(name)
        for name in ("dag_id", "dag_run_id", "state", "run_after", "start_date", "end_date")
    }


@router.get("/ops/airflow/{dag_id}/runs")
def airflow_runs(dag_id: DagId, token: AirflowToken):
    result = airflow_request(
        f"/api/v2/dags/{dag_id}/dagRuns?limit=8&order_by=-run_after",
        token=token.credentials,
    )
    return [run_summary(run) for run in result["dag_runs"]]


@router.post("/ops/airflow/{dag_id}/runs", status_code=201)
def trigger_run(dag_id: DagId, token: AirflowToken):
    dag_path = f"/api/v2/dags/{dag_id}"
    dag = airflow_request(dag_path, token=token.credentials)
    if dag["is_paused"]:
        raise HTTPException(409, "DAG на паузе. Возобновите его в Airflow.")
    run = airflow_request(
        f"{dag_path}/dagRuns",
        token=token.credentials,
        body={"dag_run_id": f"manual__dashboard__{uuid4().hex}", "logical_date": None},
    )
    return run_summary(run)
