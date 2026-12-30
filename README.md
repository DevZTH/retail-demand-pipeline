# Retail Demand Pipeline

English | [Русский](rudocs/README.md) · [Architecture](Architech.md) · [Docker guide](docker.md) · [Project specification](retail-demand-pipeline.md)

A reproducible retail data pipeline that turns synthetic sales and inventory snapshots into explainable replenishment recommendations.

## Pipeline

The generator produces sales, inventory, assortment rules and day closures. Sales travel through Kafka into PostgreSQL. Validation, forecasting and replenishment run in SQL, and FastAPI serves the published recommendations and operator dashboard.

## Getting started

Docker Compose, `make` and `openssl` are required.

```bash
make up      # create .env, build images and wait for the stack
make check   # check PostgreSQL, Kafka and Spark through Airflow
make demo    # run the control scenario
make down    # stop containers and retain data
```

| Service | Local address |
|---|---|
| Dashboard and API | http://localhost:8000/dashboard |
| Airflow | http://localhost:8080 |
| Spark UI | http://localhost:8081 |
| PostgreSQL | localhost:5432 |
| Kafka | localhost:29092 |

Airflow's username is `admin`. Its generated password is `AIRFLOW_ADMIN_PASSWORD` in the local `.env` file. The dashboard shows publication coverage and sales completeness, and lets an authenticated Airflow user trigger the demo pipeline or infrastructure check. Run statuses refresh every 15 seconds.

## Demo scenario

`make demo` resets pipeline tables and recreates the sales topic. It exercises store 17 and SKU COFFEE.

1. Target stock is 36 packs, available stock is 14, and the rounded order is **24 packs**.
2. Replay the receipts and check that the order remains 24.
3. Load an inventory revision and interrupt computation before publication. The API continues to show 24.
4. Recalculate and publish. The new recommendation is **12 packs**.

## API

- `GET /health` checks API connectivity to PostgreSQL.
- `GET /recommendations?date=YYYY-MM-DD` returns active recommendations.
- `GET /recommendation?store_id=&sku=&date=` returns one recommendation and its explanation.
- `GET /versions?store_id=&sku=&date=` returns calculation versions.
- `GET /runs` returns pipeline runs.
- `GET /export/csv?date=` exports active recommendations.

## Measurements

The performance table and SQL versus PySpark comparison remain to be produced on larger data sets. See the [architecture](Architech.md) for implementation details and current limitations.
