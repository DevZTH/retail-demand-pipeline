# From receipts to a replenishment order

English | [Русский](rudocs/Architech.md) · [Home](README.md) · [Docker](docker.md) · [Specification](retail-demand-pipeline.md)

For store 17 and SKU `COFFEE`, the control case produces an order for 24 packs on July 1, 2025. Correcting the inventory snapshot reduces the order to 12 packs. This guide follows that calculation from the dashboard to the published API response.

## Who runs the calculation

The [Compose stack](compose.yaml) uses one PostgreSQL server with two databases. By default, `airflow` holds DAG definitions and task states, while `retail` holds sales, inventory, calculations and publications.

```mermaid
sequenceDiagram
    participant UI as Browser
    participant API as FastAPI
    participant AF as Airflow API
    participant M as airflow database
    participant S as Scheduler
    participant T as Task processes
    participant R as retail database
    UI->>API: POST /ops/airflow/session
    API->>AF: POST /auth/token
    AF-->>API: Token
    API-->>UI: Token held in page memory
    UI->>API: POST /ops/airflow/retail_pipeline/runs
    API->>AF: Check pause status and create run
    AF->>M: Register run
    AF-->>API: dag_run_id and state
    API-->>UI: Run accepted
    S->>M: Check for ready tasks
    S->>T: LocalExecutor starts DAG commands
    T->>R: Load, compute and publish
    loop Every 15 seconds while the page is visible
        UI->>API: GET /ops/overview
        API->>R: Read active rows and day status
        UI->>API: GET /ops/airflow/retail_pipeline/runs
        API->>AF: Request history with token
    end
```

The DAG processor parses files in `/srv/dags`. The scheduler uses `LocalExecutor` to run tasks in separate processes inside the scheduler container. Each `BashOperator` runs scripts from `/srv/app` using `/opt/venv/bin/python`. The [retail_pipeline DAG](dags/retail_pipeline.py) has eight sequential tasks, manual scheduling and a limit of one active run.

```mermaid
flowchart LR
    init_schema --> generate --> produce --> consume --> load --> validate --> compute --> publish
```

The launch button uses the DAG defaults. The dashboard date filters the overview and CSV export. The DAG derives its business date by adding one day to `end_date`, which defaults to June 30, 2025. After sign-in, the [dashboard](app/dashboard_assets/dashboard.js) polls both DAGs. [FastAPI](app/dashboard.py) also serves the overview to signed-out users.

## What enters PostgreSQL

![How receipts, ordering rules, closures and inventory reach PostgreSQL](docs/ingestion.svg)

`init_schema` creates missing tables. The [generator](app/generator.py) writes 56 days of history for 10 stores with 100 products each, plus the control item, to the shared `exports` volume. Each generation replaces files with the same names. The fifth file, `control_inventory_fix.csv`, supplies the inventory correction in the [demo](demo.sh).

The [producer](app/producer.py) adds a `batch` identifier to each receipt line. Once production finishes, the [consumer](app/consumer.py) creates a new Kafka group, reads from the earliest retained offset and exits after five empty one-second polls. The `load` task imports the three reference files in sequence. Each command commits independently.

| Record | How repeated input is handled |
|---|---|
| Message in `sales_landing` | The hash covers the entire JSON payload, including `batch`. Reading the same message again skips it. Sending the receipt in a new batch produces a different hash. |
| Sale in `sales_events` | The key is `event_id`. The first insert selects the earliest available `received_at` for that ID. Later loads keep the existing row. |
| Rule in `product_rules` | A store and SKU identify the row. Reloading updates pack size and safety stock. |
| Closure in `day_closures` | A store and date identify the row. Reloading updates the expected event count. |
| Stock in `inventory_snapshots` | The key includes store, SKU, date and revision. Two revisions for one day coexist. |

## How the order is calculated

In [pipeline.py](app/pipeline.py), `validate`, `compute` and `publish` share the Airflow run ID. Runs share input tables. Daily totals, forecasts and orders are scoped by `run_id`.

1. **Day validation.** For each store and sale date, `validate` compares the unique event count with the closure. A match yields `complete`, a mismatch yields `incomplete`, and sales without a closure yield `unconfirmed`. If both inputs are missing, there is no day row. The dashboard displays that day as unconfirmed.
2. **Sales history.** `compute_daily` sums units by store, SKU and date from `sold_at` for complete days. An item with zero sales has no row for that day, so the average omits it even after a confirmed closure. A historical rerun can include receipts that arrived later because there is no cutoff on `received_at`.
3. **Forecast.** For each of the three target dates, SQL selects the latest four available rows on the same weekday before the business date. For Tuesday, July 1, the control item has 10 packs on each of June 3, 10, 17 and 24. Wednesday and Thursday average 12 and 9. If any target lacks four observations, the item receives `insufficient_history`.
4. **Inventory.** SQL selects the latest snapshot date before the business date and the highest revision on that date. With sufficient history and a missing snapshot, the result is `no_inventory`. With both inputs available, the result is `ok`.

| COFFEE calculation | Revision 1 | Revision 2 |
|---|---:|---:|
| Target including 5 safety packs | 10 + 12 + 9 + 5 = 36 | 36 |
| Available including delivery | 8 + 6 = 14 | 20 + 6 = 26 |
| Demand, floored at zero | 22 | 10 |
| Cases of 12, rounded up | 2 | 1 |
| Packs to order | **24** | **12** |

## What the buyer sees after a failure

```mermaid
stateDiagram-v2
    [*] --> validated: validate
    validated --> computed: compute
    computed --> computed: retry compute
    computed --> published: publish
```

These are the states of a row in the `runs` table in the `retail` database. The row becomes visible when validation commits. Earlier generator or Kafka failures appear in Airflow history. The duplicate count in `runs` is the total number of landing rows minus the number of distinct event IDs at validation time.

`compute` saves `replenishment` rows with `active=false`. The demo interrupts execution after committing the revised calculation. At this point the [API](app/main.py) and CSV still return 24 packs. The 12-pack result already appears in `/versions`, which includes unpublished rows. Retrying `compute` replaces the results for that run.

In one transaction, `publish` deactivates all rows for the business date, activates the selected run's rows for eligible stores and updates `runs`. After commit the control order is 12. Rolling back this transaction preserves the previous publication.

**A quantity conflict has a different outcome.** Validation records pairs with the same `event_id`, different quantities and different receipt times in `sales_conflicts`. Publication skips stores with conflicts recorded for the current run. Once committed, an affected store loses its previous active version for that date. Later validations skip previously recorded event IDs during conflict detection, so the same conflict can stop blocking the store.

## How to verify the result

After publication, open the [control order](http://localhost:8000/recommendation?store_id=17&sku=COFFEE&date=2025-07-01) and [version history](http://localhost:8000/versions?store_id=17&sku=COFFEE&date=2025-07-01). Match the `run_id` with the [calculation log](http://localhost:8000/runs). Dashboard coverage counts stores with at least one active row. Ready recommendations count only items with status `ok`.

The separate [infrastructure check](app/infra_check.py) verifies PostgreSQL connectivity, a Kafka message round trip and Spark execution. Spark reads integers 1 through 1,000 via JDBC and verifies that their sum is 500,500. PostgreSQL computes the forecast and order.

`make demo` runs scripts through one-off `api` containers outside Airflow, deletes the sales topic and clears pipeline tables. On a fresh database, first create the schema with `docker compose run --rm api python /srv/app/pipeline.py init` because `init --reset` runs `TRUNCATE` before creating tables.
