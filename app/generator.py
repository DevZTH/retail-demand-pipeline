#!/usr/bin/env python3
"""Детерминированный генератор синтетических данных.

Одинаковые параметры дают одинаковые выгрузки. Контрольный набор
(магазин 17, кофе COFFEE) задаётся отдельно и повторяем при любом запуске.
"""

import argparse
import csv
import random
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

CONTROL_STORE = 17
CONTROL_SKU = "COFFEE"
CONTROL_FORECAST = (10, 12, 9)
CONTROL_ON_HAND = 8
CONTROL_INBOUND = 6
CONTROL_PACK = 12
CONTROL_SAFETY = 5
HORIZON = 3


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument(
        "--end-date",
        type=date.fromisoformat,
        default=date(2025, 6, 30),
        help="последний день истории",
    )
    parser.add_argument("--days", type=int, default=56)
    parser.add_argument("--stores", type=int, default=10)
    parser.add_argument("--skus", type=int, default=100)
    parser.add_argument(
        "--max-events",
        type=int,
        default=10,
        help="максимум чеков на магазин в день",
    )
    parser.add_argument("--out", type=Path, default=Path("/srv/exports"))
    args = parser.parse_args()

    rng = random.Random(args.seed)
    run_date = args.end_date + timedelta(days=1)
    days = [
        args.end_date - timedelta(days=args.days - 1 - i)
        for i in range(args.days)
    ]
    skus = [f"SKU-{i:04d}" for i in range(1, args.skus + 1)]

    # Контрольный набор: forecast для целевых дней недели
    # совпадает с CONTROL_FORECAST.
    pattern = {}
    for offset, value in zip(range(HORIZON), CONTROL_FORECAST):
        pattern[(run_date + timedelta(days=offset)).isoweekday()] = value

    sales_rows: list[list] = []
    inventory_rows: list[list] = []
    rules_rows: list[list] = []
    closure_rows: list[list] = []

    for store in range(1, args.stores + 1):
        if store == CONTROL_STORE:
            continue
        for sku in skus:
            rules_rows.append(
                [store, sku, rng.choice([6, 12, 24]), rng.randint(0, 8)]
            )
        for day in days:
            n = rng.randint(0, args.max_events)
            events = []
            for seq in range(n):
                sku = rng.choice(skus)
                tag = rng.getrandbits(40)
                sold = datetime(
                    day.year,
                    day.month,
                    day.day,
                    rng.randint(0, 23),
                    rng.randint(0, 59),
                    tzinfo=timezone.utc,
                )
                units = rng.randint(1, 9)
                events.append(
                    (
                        f"ev-{store}-{day.isoformat()}-{seq}-{tag}",
                        store,
                        sku,
                        sold,
                        units,
                    )
                )
            # Повторы: тот же event_id, тот же объём, позже получен
            for event_id, store_, sku, sold, units in events:
                if rng.random() < 0.05:
                    sales_rows.append(
                        [
                            event_id,
                            store,
                            sku,
                            sold,
                            sold + timedelta(hours=rng.randint(1, 48)),
                            units,
                        ]
                    )
            # Обычные чеки с задержкой поступления
            for event_id, store_, sku, sold, units in events:
                received = sold + timedelta(
                    minutes=rng.randint(0, 59), hours=rng.randint(0, 72)
                )
                sales_rows.append(
                    [event_id, store, sku, sold, received, units]
                )
            # Закрытие дня: часть дней без подтверждения или неполная
            expected = len(events)
            if rng.random() < 0.10:
                continue  # день не подтверждён
            if expected >= 2 and rng.random() < 0.20:
                expected -= 2  # выгрузка неполная
            closure_rows.append([store, day, expected])
            # Остатки на закрытие дня
            for sku in skus:
                inventory_rows.append(
                    [
                        store,
                        sku,
                        day,
                        1,
                        rng.randint(0, 50),
                        rng.randint(0, 10),
                    ]
                )

    # Контрольный магазин и товар
    rules_rows.append(
        [CONTROL_STORE, CONTROL_SKU, CONTROL_PACK, CONTROL_SAFETY]
    )
    for day in days:
        value = pattern.get(day.isoweekday(), 0)
        if value:
            sold = datetime(
                day.year, day.month, day.day, 12, 0, tzinfo=timezone.utc
            )
            sales_rows.append(
                [
                    f"ctrl-{CONTROL_STORE}-{CONTROL_SKU}-{day.isoformat()}",
                    CONTROL_STORE,
                    CONTROL_SKU,
                    sold,
                    sold + timedelta(hours=rng.randint(0, 5)),
                    value,
                ]
            )
        closure_rows.append([CONTROL_STORE, day, 1 if value else 0])
    inventory_rows.append(
        [
            CONTROL_STORE,
            CONTROL_SKU,
            args.end_date,
            1,
            CONTROL_ON_HAND,
            CONTROL_INBOUND,
        ]
    )

    args.out.mkdir(parents=True, exist_ok=True)

    def write(name: str, header: list[str], rows: list[list]) -> None:
        with (args.out / name).open("w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(header)
            writer.writerows(rows)

    write(
        "sales.csv",
        ["event_id", "store_id", "sku", "sold_at", "received_at", "units"],
        sales_rows,
    )
    write(
        "inventory.csv",
        [
            "store_id",
            "sku",
            "business_date",
            "revision",
            "on_hand",
            "inbound_today",
        ],
        inventory_rows,
    )
    write(
        "rules.csv",
        ["store_id", "sku", "pack_size", "safety_stock"],
        rules_rows,
    )
    write(
        "closures.csv",
        ["store_id", "business_date", "expected_unique_events"],
        closure_rows,
    )
    # Исправленный снимок остатков: новая ревизия для контрольного набора
    write(
        "control_inventory_fix.csv",
        [
            "store_id",
            "sku",
            "business_date",
            "revision",
            "on_hand",
            "inbound_today",
        ],
        [[CONTROL_STORE, CONTROL_SKU, args.end_date, 2, 20, CONTROL_INBOUND]],
    )

    print(
        f"Генератор: seed={args.seed}, история {args.days} дней до "
        f"{args.end_date}, "
        f"день расчёта {run_date}, stores={args.stores}, skus={args.skus}"
    )
    print(
        f"Выгрузки в {args.out}: sales={len(sales_rows)}, "
        f"inventory={len(inventory_rows)}, "
        f"rules={len(rules_rows)}, closures={len(closure_rows)}"
    )


if __name__ == "__main__":
    main()
