#!/usr/bin/env python3
"""Читает топик Kafka в sales_landing до момента простоя.

Идемпотентность: вставка по хешу полезной нагрузки, повторные
сообщения не создают дубликатов в landing.
"""

import argparse
import hashlib
import json
import os
import uuid

import psycopg
from confluent_kafka import Consumer

DDL = """
CREATE TABLE IF NOT EXISTS sales_landing (
    payload_hash TEXT PRIMARY KEY,
    event_id TEXT NOT NULL,
    store_id INTEGER NOT NULL,
    sku TEXT NOT NULL,
    sold_date DATE NOT NULL,
    received_at TIMESTAMPTZ NOT NULL,
    units INTEGER NOT NULL
);
"""


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--topic", default="sales_events")
    parser.add_argument(
        "--idle",
        type=int,
        default=5,
        help="остановиться после这么简单 сек без сообщений",
    )
    args = parser.parse_args()

    conn = psycopg.connect()
    conn.execute(DDL)
    conn.commit()

    consumer = Consumer(
        {
            "bootstrap.servers": os.environ.get(
                "KAFKA_BOOTSTRAP", "kafka:9092"
            ),
            "group.id": f"retail-consumer-{uuid.uuid4().hex}",
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe([args.topic])

    inserted = 0
    skipped = 0
    idle = 0
    while idle < args.idle:
        message = consumer.poll(1)
        if message is None:
            idle += 1
            continue
        if message.error():
            raise RuntimeError(f"Kafka: {message.error()}")
        payload = json.loads(message.value())
        digest = hashlib.sha256(
            json.dumps(payload, sort_keys=True).encode()
        ).hexdigest()
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO sales_landing (payload_hash, event_id, store_id, "
                "sku, "
                "sold_date, received_at, units) VALUES (%s, %s, %s, %s, %s, "
                "%s, %s) "
                "ON CONFLICT (payload_hash) DO NOTHING",
                (
                    digest,
                    payload["event_id"],
                    payload["store_id"],
                    payload["sku"],
                    payload["sold_at"][:10],
                    payload["received_at"],
                    payload["units"],
                ),
            )
            if cur.rowcount:
                inserted += 1
            else:
                skipped += 1
        idle = 0
    conn.commit()
    consumer.close()
    print(
        f"Kafka -> landing: добавлено {inserted}, пропущено дубликатов "
        f"{skipped}"
    )


if __name__ == "__main__":
    main()
