import psycopg
from psycopg.rows import dict_row
from decimal import Decimal
from datetime import date as _date, datetime
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import PlainTextResponse
from fastapi.staticfiles import StaticFiles

from .dashboard import STATIC_DIR, router as dashboard_router

app = FastAPI(title="Retail Demand Pipeline")
app.include_router(dashboard_router)
app.mount("/dashboard-assets", StaticFiles(directory=STATIC_DIR), name="dashboard-assets")


def _jsonable(value):
    if isinstance(value, (_date, datetime)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    return value


def query(sql, params=None):
    with psycopg.connect(row_factory=dict_row) as conn:
        return [
            {k: _jsonable(v) for k, v in row.items()}
            for row in conn.execute(sql, params)
        ]


@app.get("/health")
def health() -> dict[str, str]:
    with psycopg.connect(connect_timeout=3) as conn:
        conn.execute("SELECT 1")
    return {"status": "ok"}


@app.get("/recommendations")
def recommendations(
    date: str = Query(..., description="день расчёта YYYY-MM-DD")
):
    rows = query(
        "SELECT store_id, sku, status, target, available, demand, pack_size, "
        "safety_stock, "
        "boxes, units_ordered, explanation FROM replenishment "
        "WHERE active AND business_date = %s ORDER BY store_id, sku",
        (date,),
    )
    return {"date": date, "count": len(rows), "recommendations": rows}


@app.get("/recommendation")
def recommendation(store_id: int, sku: str, date: str = Query(...)):
    rows = query(
        "SELECT * FROM replenishment WHERE active AND business_date = %s "
        "AND store_id = %s AND sku = %s",
        (date, store_id, sku),
    )
    if not rows:
        raise HTTPException(status_code=404, detail="recommendation not found")
    return rows[0]


@app.get("/versions")
def versions(store_id: int, sku: str, date: str = Query(...)):
    rows = query(
        "SELECT run_id, status, target, available, demand, boxes, "
        "units_ordered, "
        "explanation, active, created_at FROM replenishment "
        "WHERE business_date = %s AND store_id = %s AND sku = %s "
        "ORDER BY created_at",
        (date, store_id, sku),
    )
    for prev, cur in zip(rows, rows[1:]):
        changes = []
        for field in (
            "on_hand",
            "inbound_today",
            "target",
            "available",
            "demand",
        ):
            a = (prev.get("explanation") or {}).get(field)
            b = (cur.get("explanation") or {}).get(field)
            if a != b:
                changes.append(f"{field}: {a} -> {b}")
        cur["reason"] = changes
    return {"store_id": store_id, "sku": sku, "date": date, "versions": rows}


@app.get("/runs")
def runs(limit: int = 50):
    return query(
        "SELECT * FROM runs ORDER BY started_at DESC LIMIT %s", (limit,)
    )


@app.get("/export/csv")
def export_csv(date: str = Query(...)):
    rows = query(
        "SELECT store_id, sku, status, target, available, demand, pack_size, "
        "safety_stock, boxes, units_ordered FROM replenishment "
        "WHERE active AND business_date = %s ORDER BY store_id, sku",
        (date,),
    )
    header = (
        "store_id,sku,status,target,available,demand,pack_size,"
        "safety_stock,boxes,units_ordered"
    )
    lines = [header]
    for r in rows:
        lines.append(
            f"{r['store_id']},{r['sku']},{r['status']},{r['target']},"
            f"{r['available']},{r['demand']},{r['pack_size']},"
            f"{r['safety_stock']},{r['boxes']},{r['units_ordered']}"
        )
    return PlainTextResponse("\n".join(lines), media_type="text/csv")
