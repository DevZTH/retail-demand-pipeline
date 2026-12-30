#!/usr/bin/env python3
"""Отчёт о качестве прогноза на последних 14 complete днях.

Сравнивает прогноз (среднее четырёх дней того же дня недели) с простым
ориентиром — продажами в тот же день предыдущей недели. Отмечает дни,
когда товар закончился: продажи в такие дни занижают реальный спрос.
"""

import argparse
from pathlib import Path

import psycopg
from psycopg.rows import dict_row

SQL = """
WITH days AS (
  SELECT business_date FROM day_status WHERE status = 'complete'
  ORDER BY business_date DESC LIMIT 14
),
actual AS (
  SELECT e.store_id, e.sku, e.sold_date AS day, sum(e.units) AS units
  FROM sales_events e
  JOIN days d ON d.business_date = e.sold_date
  JOIN day_status ds ON ds.store_id = e.store_id
   AND ds.business_date = e.sold_date
   AND ds.status = 'complete'
  GROUP BY 1, 2, 3
),
pred AS (
  SELECT a.store_id, a.sku, a.day, a.units AS actual,
    (SELECT avg(x) FROM (
       SELECT sum(e2.units) AS u FROM sales_events e2
       JOIN day_status ds2 ON ds2.store_id = e2.store_id
        AND ds2.business_date = e2.sold_date
        AND ds2.status = 'complete'
       WHERE e2.store_id = a.store_id AND e2.sku = a.sku
         AND e2.sold_date < a.day
         AND extract(isodow FROM e2.sold_date)
             = extract(isodow FROM a.day)
       GROUP BY e2.sold_date ORDER BY e2.sold_date DESC LIMIT 4
    ) t) AS predicted,
    (SELECT sum(e3.units) FROM sales_events e3
     JOIN day_status ds3 ON ds3.store_id = e3.store_id
      AND ds3.business_date = e3.sold_date
      AND ds3.status = 'complete'
     WHERE e3.store_id = a.store_id AND e3.sku = a.sku
       AND e3.sold_date = a.day - 7) AS baseline,
    (SELECT i.on_hand FROM inventory_snapshots i
     WHERE i.store_id = a.store_id AND i.sku = a.sku
       AND i.business_date = a.day
     ORDER BY i.revision DESC LIMIT 1) AS on_hand
  FROM actual a
)
SELECT day,
  count(*) AS positions,
  count(predicted) AS with_forecast,
  round(avg(abs(predicted - actual))
        FILTER (WHERE predicted IS NOT NULL), 2) AS mae,
  round(avg(abs(baseline - actual))
        FILTER (WHERE baseline IS NOT NULL), 2) AS mae_baseline,
  count(*) FILTER (WHERE on_hand = 0) AS sold_out_days
FROM pred
GROUP BY day ORDER BY day
"""


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, help="записать отчёт в markdown")
    args = parser.parse_args()

    conn = psycopg.connect(row_factory=dict_row)
    rows = [dict(r) for r in conn.execute(SQL)]
    total = sum(r["positions"] for r in rows)
    with_fc = sum(r["with_forecast"] for r in rows)
    mae = sum(r["mae"] or 0 for r in rows) / max(len(rows), 1)
    sold_out = sum(r["sold_out_days"] for r in rows)
    lines = [
        "# Отчёт о качестве прогноза",
        "",
        f"- Позиций за窗口: {total}",
        (
            f"- Доля с прогнозом: {with_fc / total:.2f}"
            if total
            else "нет данных"
        ),
        f"- Средний MAE (прогноз vs факт): {mae:.2f} шт",
        f"- Дней с закончившимся товаром: {sold_out}",
        "",
        "| день | позиций | с прогнозом | MAE | базовый MAE |",
        "|---|---:|---:|---:|---:|---:|",
    ]
    for r in rows:
        lines.append(
            f"| {r['day']} | {r['positions']} | {r['with_forecast']} | "
            f"{r['mae']} | "
            f"{r['mae_baseline']} | {r['sold_out_days']} |"
        )
    text = "\n".join(lines)
    print(text)
    if args.out:
        args.out.write_text(text + "\n")


if __name__ == "__main__":
    main()
