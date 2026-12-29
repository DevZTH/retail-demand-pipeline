import psycopg
from fastapi import FastAPI

app = FastAPI(title="Retail Demand Pipeline")


@app.get("/health")
def health() -> dict[str, str]:
    # Параметры подключения берутся из переменных PG*
    with psycopg.connect(connect_timeout=3) as conn:
        conn.execute("SELECT 1")
    return {"status": "ok"}
