#!/usr/bin/env python3
"""Шаги пайплайна: init, загрузка выгрузок, валидация, расчёт, публикация.

Правила из спецификации:
- дедупликация по event_id, конфликт объёмов -> журнал и блокировка публикации;
- полнота дня по закрытию, иначе статус incomplete/unconfirmed;
- прогноз по четырём предыдущим дням того же дня недели;
- публикация атомарна по магазину, повтор не создаёт вторую активную версию.
"""

import argparse
import csv
import json
import sys
import uuid
from datetime import date

import psycopg
from psycopg.rows import dict_row

SCHEMA = """
CREATE TABLE IF NOT EXISTS sales_landing (
    payload_hash TEXT PRIMARY KEY,
    event_id TEXT NOT NULL,
    store_id INTEGER NOT NULL,
    sku TEXT NOT NULL,
    sold_date DATE NOT NULL,
    received_at TIMESTAMPTZ NOT NULL,
    units INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS sales_events (
    event_id TEXT PRIMARY KEY,
    store_id INTEGER NOT NULL,
    sku TEXT NOT NULL,
    sold_date DATE NOT NULL,
    received_at TIMESTAMPTZ NOT NULL,
    units INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS sales_conflicts (
    id BIGSERIAL PRIMARY KEY,
    run_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    store_id INTEGER NOT NULL,
    sku TEXT NOT NULL,
    units_a INTEGER NOT NULL,
    units_b INTEGER NOT NULL,
    received_a TIMESTAMPTZ NOT NULL,
    received_b TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS day_closures (
    store_id INTEGER NOT NULL,
    business_date DATE NOT NULL,
    expected_unique_events INTEGER NOT NULL,
    PRIMARY KEY (store_id, business_date)
);
CREATE TABLE IF NOT EXISTS day_status (
    store_id INTEGER NOT NULL,
    business_date DATE NOT NULL,
    status TEXT NOT NULL,
    unique_events INTEGER NOT NULL,
    expected INTEGER,
    PRIMARY KEY (store_id, business_date)
);
CREATE TABLE IF NOT EXISTS rejected_records (
    id BIGSERIAL PRIMARY KEY,
    run_id TEXT NOT NULL,
    store_id INTEGER,
    business_date DATE,
    reason TEXT NOT NULL,
    detail JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS inventory_snapshots (
    store_id INTEGER NOT NULL,
    sku TEXT NOT NULL,
    business_date DATE NOT NULL,
    revision INTEGER NOT NULL,
    on_hand INTEGER NOT NULL,
    inbound_today INTEGER NOT NULL,
    PRIMARY KEY (store_id, sku, business_date, revision)
);
CREATE TABLE IF NOT EXISTS product_rules (
    store_id INTEGER NOT NULL,
    sku TEXT NOT NULL,
    pack_size INTEGER NOT NULL,
    safety_stock INTEGER NOT NULL,
    PRIMARY KEY (store_id, sku)
);
CREATE TABLE IF NOT EXISTS compute_daily (
    run_id TEXT NOT NULL,
    store_id INTEGER NOT NULL,
    sku TEXT NOT NULL,
    day DATE NOT NULL,
    units INTEGER NOT NULL,
    PRIMARY KEY (run_id, store_id, sku, day)
);
CREATE TABLE IF NOT EXISTS forecast (
    run_id TEXT NOT NULL,
    store_id INTEGER NOT NULL,
    sku TEXT NOT NULL,
    target_date DATE NOT NULL,
    predicted NUMERIC,
    status TEXT NOT NULL,
    PRIMARY KEY (run_id, store_id, sku, target_date)
);
CREATE TABLE IF NOT EXISTS replenishment (
    id BIGSERIAL PRIMARY KEY,
    run_id TEXT NOT NULL,
    business_date DATE NOT NULL,
    store_id INTEGER NOT NULL,
    sku TEXT NOT NULL,
    status TEXT NOT NULL,
    target INTEGER,
    available INTEGER,
    demand INTEGER,
    pack_size INTEGER,
    safety_stock INTEGER,
    boxes INTEGER,
    units_ordered INTEGER,
    forecast JSONB,
    explanation JSONB,
    active BOOLEAN NOT NULL DEFAULT false,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS replenishment_active_idx
    ON replenishment (business_date, store_id, sku) WHERE active;
CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY,
    business_date DATE,
    status TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at TIMESTAMPTZ,
    duplicates INTEGER NOT NULL DEFAULT 0,
    conflicts INTEGER NOT NULL DEFAULT 0,
    stores_published INTEGER NOT NULL DEFAULT 0,
    notes JSONB
);
"""


def connect():
    return psycopg.connect(row_factory=dict_row)


def cmd_init(conn, args) -> None:
    if getattr(args, "reset", False):
        conn.execute(
            "TRUNCATE sales_landing, sales_events, sales_conflicts, "
            "day_closures, "
            "day_status, rejected_records, inventory_snapshots, "
            "product_rules, "
            "compute_daily, forecast, replenishment, runs RESTART IDENTITY"
        )
    conn.execute(SCHEMA)
    conn.commit()
    print(
        "init: схема создана" + (" (с очисткой данных)" if args.reset else "")
    )


def _load_csv(conn, path, table, keys, columns):
    with open(path, newline="") as f:
        rows = list(csv.DictReader(f))
    if not rows:
        print(f"load {table}: пусто в {path}")
        return
    set_cols = [c for c in columns if c not in keys]
    placeholders = ", ".join(["%s"] * len(columns))
    sql = (
        f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({placeholders}) "
        f"ON CONFLICT ({', '.join(keys)}) DO UPDATE SET "
        f"{', '.join(c + ' = EXCLUDED.' + c for c in set_cols)}"
    )
    values = [tuple(row[c] for c in columns) for row in rows]
    with conn.cursor() as cur:
        cur.executemany(sql, values)
    conn.commit()
    print(f"load {table}: {len(values)} строк из {path}")


def cmd_load(conn, args) -> None:
    if args.kind == "rules":
        _load_csv(
            conn,
            args.file,
            "product_rules",
            ["store_id", "sku"],
            ["store_id", "sku", "pack_size", "safety_stock"],
        )
    elif args.kind == "inventory":
        _load_csv(
            conn,
            args.file,
            "inventory_snapshots",
            ["store_id", "sku", "business_date", "revision"],
            [
                "store_id",
                "sku",
                "business_date",
                "revision",
                "on_hand",
                "inbound_today",
            ],
        )
    elif args.kind == "closures":
        _load_csv(
            conn,
            args.file,
            "day_closures",
            ["store_id", "business_date"],
            ["store_id", "business_date", "expected_unique_events"],
        )
    else:
        sys.exit(f"load: неизвестный kind {args.kind}")


def cmd_validate(conn, args) -> None:
    run_id = args.run_id or uuid.uuid4().hex
    registered = conn.execute(
        "INSERT INTO runs (run_id, status) VALUES (%s, 'validated') "
        "ON CONFLICT (run_id) DO NOTHING RETURNING run_id",
        (run_id,),
    ).fetchone()
    if not registered:
        print(f"validate: запуск {run_id} уже прошёл валидацию")
        return
    conn.execute(
        "UPDATE runs SET duplicates = ("
        " (SELECT count(*) FROM sales_landing) - (SELECT count(DISTINCT "
        "event_id) FROM sales_landing)"
        ") WHERE run_id = %s",
        (run_id,),
    )
    conn.execute(
        "INSERT INTO sales_events (event_id, store_id, sku, sold_date, "
        "received_at, units) "
        "SELECT DISTINCT ON (event_id) event_id, store_id, sku, sold_date, "
        "received_at, units "
        "FROM sales_landing ORDER BY event_id, received_at "
        "ON CONFLICT (event_id) DO NOTHING"
    )
    conn.execute(
        "INSERT INTO sales_conflicts (run_id, event_id, store_id, sku, "
        "units_a, units_b, "
        "received_a, received_b) "
        "SELECT %s, a.event_id, a.store_id, a.sku, a.units, b.units, "
        "a.received_at, b.received_at "
        "FROM sales_landing a JOIN sales_landing b ON a.event_id = b.event_id "
        "WHERE a.units <> b.units AND a.received_at < b.received_at "
        "AND NOT EXISTS (SELECT 1 FROM sales_conflicts c "
        "WHERE c.event_id = a.event_id)",
        (run_id,),
    )
    conflicts = conn.execute(
        "SELECT count(*) AS n FROM sales_conflicts WHERE run_id = %s",
        (run_id,),
    ).fetchone()["n"]
    conn.execute(
        "UPDATE runs SET conflicts = %s WHERE run_id = %s", (conflicts, run_id)
    )

    conn.execute(
        "INSERT INTO day_status (store_id, business_date, status, "
        "unique_events, expected) "
        "SELECT COALESCE(s.store_id, c.store_id), COALESCE(s.sold_date, "
        "c.business_date), "
        "CASE WHEN c.expected_unique_events IS NULL THEN 'unconfirmed' "
        "WHEN COALESCE(s.cnt, 0) = c.expected_unique_events THEN 'complete' "
        "ELSE 'incomplete' END, COALESCE(s.cnt, 0), c.expected_unique_events "
        "FROM (SELECT store_id, sold_date, count(DISTINCT event_id) AS cnt "
        "FROM sales_events GROUP BY 1, 2) s "
        "FULL OUTER JOIN day_closures c ON c.store_id = s.store_id "
        "AND c.business_date = s.sold_date "
        "ON CONFLICT (store_id, business_date) DO UPDATE SET "
        "status = EXCLUDED.status, unique_events = EXCLUDED.unique_events, "
        "expected = EXCLUDED.expected"
    )
    conn.execute(
        "INSERT INTO rejected_records (run_id, store_id, business_date, "
        "reason, detail) "
        "SELECT %s, store_id, business_date, "
        "CASE WHEN status = 'incomplete' THEN 'incomplete day export' "
        "ELSE 'day not confirmed' END, "
        "jsonb_build_object('unique_events', unique_events, 'expected', "
        "expected) "
        "FROM day_status WHERE status <> 'complete'",
        (run_id,),
    )
    conn.commit()
    duplicates = conn.execute(
        "SELECT duplicates FROM runs WHERE run_id = %s",
        (run_id,),
    ).fetchone()["duplicates"]
    rejected = conn.execute(
        "SELECT count(*) AS n FROM rejected_records WHERE run_id = %s",
        (run_id,),
    ).fetchone()["n"]
    print(
        f"validate: run {run_id}, дублей {duplicates}, "
        f"конфликтов {conflicts}, отклонено {rejected}"
        f"отклонено {rejected}"
    )


def _latest_run(conn, statuses):
    if isinstance(statuses, str):
        statuses = [statuses]
    row = conn.execute(
        "SELECT run_id FROM runs WHERE status = ANY(%s) "
        "ORDER BY started_at DESC LIMIT 1",
        (statuses,),
    ).fetchone()
    if not row:
        sys.exit(f"нет запуска в статусе {statuses}")
    return row["run_id"]


def cmd_compute(conn, args) -> None:
    run_id = args.run_id or _latest_run(conn, ["validated", "computed"])
    business_date = (
        args.business_date
        or conn.execute(
            "SELECT max(business_date) + 1 AS d FROM day_closures"
        ).fetchone()["d"]
    )
    if not business_date:
        sys.exit("compute: нет закрытий, день расчёта не вычислить")
    run = conn.execute(
        "UPDATE runs SET status = 'computed', business_date = %s "
        "WHERE run_id = %s AND status IN ('validated', 'computed') RETURNING run_id",
        (business_date, run_id),
    ).fetchone()
    if not run:
        sys.exit(f"compute: запуск {run_id} недоступен для расчёта")

    conn.execute("DELETE FROM compute_daily WHERE run_id = %s", (run_id,))
    conn.execute(
        "INSERT INTO compute_daily (run_id, store_id, sku, day, units) "
        "SELECT %s, e.store_id, e.sku, e.sold_date, sum(e.units) "
        "FROM sales_events e "
        "JOIN day_status d ON d.store_id = e.store_id AND d.business_date = "
        "e.sold_date "
        "AND d.status = 'complete' "
        "GROUP BY 1, 2, 3, 4",
        (run_id,),
    )

    conn.execute("DELETE FROM forecast WHERE run_id = %s", (run_id,))
    conn.execute(
        "INSERT INTO forecast (run_id, store_id, sku, target_date, predicted, "
        "status) "
        "WITH targets AS ( "
        " SELECT r.store_id, r.sku, (%s::date + (n - 1)) AS target_date "
        " FROM product_rules r CROSS JOIN generate_series(1, 3) n "
        "), obs AS ( "
        " SELECT t.store_id, t.sku, t.target_date, "
        " (SELECT array_agg(cd.units ORDER BY cd.day DESC) "
        "  FROM (SELECT day, units FROM compute_daily "
        "        WHERE run_id = %s AND store_id = t.store_id AND sku = t.sku "
        "        AND day < %s::date "
        "        AND extract(isodow FROM day) = extract(isodow FROM "
        "t.target_date) "
        "        ORDER BY day DESC LIMIT 4) cd) AS vals "
        " FROM targets t "
        ") "
        "SELECT %s, store_id, sku, target_date, "
        "CASE WHEN cnt = 4 THEN round(total::numeric / cnt, 2) END, "
        "CASE WHEN cnt = 4 THEN 'ok' ELSE 'insufficient_history' END "
        "FROM (SELECT store_id, sku, target_date, "
        "coalesce(array_length(vals, 1), 0) AS cnt, "
        "coalesce((SELECT sum(x) FROM unnest(vals) AS x), 0) AS total "
        "FROM obs) o",
        (business_date, run_id, business_date, run_id),
    )

    conn.execute("DELETE FROM replenishment WHERE run_id = %s", (run_id,))
    conn.execute(
        "INSERT INTO replenishment (run_id, business_date, store_id, sku, "
        "status, target, "
        "available, demand, pack_size, safety_stock, boxes, units_ordered, "
        "forecast, "
        "explanation, active) "
        "WITH base AS ( "
        " SELECT r.store_id, r.sku, r.pack_size, r.safety_stock, "
        " f.ok_days, f.detail, inv.on_hand, inv.inbound_today, "
        " CASE WHEN f.ok_days = 3 THEN f.total + r.safety_stock "
        " END AS target, "
        " CASE WHEN inv.on_hand IS NOT NULL THEN inv.on_hand + "
        "inv.inbound_today END AS available "
        " FROM product_rules r "
        " LEFT JOIN LATERAL ( "
        "  SELECT count(*) FILTER (WHERE status = 'ok') AS ok_days, "
        "  coalesce(sum(predicted) FILTER (WHERE status = 'ok'), 0) AS total, "
        "  jsonb_object_agg(target_date::text, predicted) AS detail "
        "  FROM forecast WHERE run_id = %s AND store_id = r.store_id "
        " AND sku = r.sku "
        " ) f ON true "
        " LEFT JOIN LATERAL ( "
        "  SELECT on_hand, inbound_today FROM inventory_snapshots i "
        "  WHERE i.store_id = r.store_id AND i.sku = r.sku "
        "  AND i.business_date < %s::date "
        "  ORDER BY i.business_date DESC, i.revision DESC LIMIT 1 "
        " ) inv ON true "
        "), calc AS ( "
        " SELECT base.*, CASE WHEN target IS NOT NULL AND available IS NOT "
        "NULL "
        " THEN greatest(0, target - available) END AS demand FROM base "
        ") "
        "SELECT %s, %s::date, store_id, sku, "
        "CASE WHEN ok_days = 3 AND on_hand IS NOT NULL THEN 'ok' "
        "WHEN ok_days < 3 THEN 'insufficient_history' "
        "ELSE 'no_inventory' END, "
        "target, available, demand, pack_size, safety_stock, "
        "CASE WHEN demand IS NOT NULL THEN ceil(demand::numeric / "
        "pack_size)::int END, "
        "CASE WHEN demand IS NOT NULL THEN ceil(demand::numeric / "
        "pack_size)::int * pack_size END, "
        "detail, "
        "jsonb_build_object('forecast', detail, 'safety_stock', safety_stock, "
        "'target', target, 'on_hand', on_hand, 'inbound_today', "
        "inbound_today, "
        "'available', available, 'demand', demand, 'pack_size', pack_size, "
        "'boxes', CASE WHEN demand IS NOT NULL THEN ceil(demand::numeric / "
        "pack_size)::int END, "
        "'units_ordered', CASE WHEN demand IS NOT NULL THEN "
        "ceil(demand::numeric / pack_size)::int * pack_size END), "
        "false FROM calc",
        (run_id, business_date, run_id, business_date),
    )
    conn.commit()
    print(f"compute: run {run_id}, день {business_date}")
    if args.fail_before_publish:
        print("compute: прерывание перед публикацией (демо сбоя)")
        sys.exit(3)


def cmd_publish(conn, args) -> None:
    run_id = args.run_id or _latest_run(conn, "computed")
    business_date = (
        args.business_date
        or conn.execute(
            "SELECT business_date FROM runs WHERE run_id = %s",
            (run_id,),
        ).fetchone()["business_date"]
    )
    if not business_date:
        sys.exit("publish: нет дня расчёта")
    blocked = [
        r["store_id"]
        for r in conn.execute(
            "SELECT DISTINCT store_id FROM sales_conflicts WHERE run_id = %s",
            (run_id,),
        )
    ]
    with conn.transaction():
        conn.execute(
            "UPDATE replenishment SET active = false "
            "WHERE business_date = %s AND active",
            (business_date,),
        )
        if blocked:
            conn.execute(
                "UPDATE replenishment SET active = true "
                "WHERE business_date = %s AND run_id = %s "
                "AND NOT store_id = ANY(%s)",
                (business_date, run_id, blocked),
            )
        else:
            conn.execute(
                "UPDATE replenishment SET active = true "
                "WHERE business_date = %s AND run_id = %s",
                (business_date, run_id),
            )
        stores = conn.execute(
            "SELECT count(DISTINCT store_id) AS n FROM replenishment "
            "WHERE business_date = %s AND run_id = %s AND active",
            (business_date, run_id),
        ).fetchone()["n"]
        conn.execute(
            "UPDATE runs SET status = 'published', finished_at = now(), "
            "stores_published = %s, notes = %s WHERE run_id = %s",
            (stores, json.dumps({"blocked_stores": blocked}), run_id),
        )
    conn.commit()
    print(
        f"publish: run {run_id}, день {business_date}, магазинов {stores}, "
        f"заблокировано {blocked or 'нет'})"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "command", choices=["init", "load", "validate", "compute", "publish"]
    )
    parser.add_argument("--kind", choices=["rules", "inventory", "closures"])
    parser.add_argument("--file")
    parser.add_argument("--run-id")
    parser.add_argument("--business-date", type=date.fromisoformat)
    parser.add_argument("--fail-before-publish", action="store_true")
    parser.add_argument(
        "--reset",
        action="store_true",
        help="init: очистить таблицы перед созданием схемы",
    )
    args = parser.parse_args()
    if args.command == "load" and not args.file:
        sys.exit("load: нужен --file")
    if args.command == "load" and not args.kind:
        sys.exit("load: нужен --kind")
    conn = connect()
    handler = {
        "init": cmd_init,
        "load": cmd_load,
        "validate": cmd_validate,
        "compute": cmd_compute,
        "publish": cmd_publish,
    }[args.command]
    handler(conn, args)


if __name__ == "__main__":
    main()
