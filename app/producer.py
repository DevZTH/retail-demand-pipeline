#!/usr/bin/env python3
"""Публикует чеки из sales.csv в топик Kafka.

--replay-control имитирует повторную выгрузку контрольных чеков:
те же event_id, новый received_at — для проверки подсчёта дублей.
"""

import argparse
import csv
import json
import os
import uuid
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Producer

CONTROL_STORE = 17
CONTROL_SKU = "COFFEE"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sales", type=Path, required=True)
    parser.add_argument("--topic", default="sales_events")
    parser.add_argument(
        "--replay-control",
        action="store_true",
        help="переотправить только контрольные чеки с новым received_at",
    )
    args = parser.parse_args()

    producer = Producer(
        {"bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")}
    )
    batch = uuid.uuid4().hex
    sent = 0
    with args.sales.open(newline="") as f:
        for row in csv.DictReader(f):
            if args.replay_control and (
                int(row["store_id"]) != CONTROL_STORE
                or row["sku"] != CONTROL_SKU
            ):
                continue
            received = (
                datetime.now(timezone.utc).isoformat()
                if args.replay_control
                else row["received_at"]
            )
            payload = {
                "event_id": row["event_id"],
                "store_id": int(row["store_id"]),
                "sku": row["sku"],
                "sold_at": row["sold_at"],
                "received_at": received,
                "units": int(row["units"]),
                "batch": batch,
            }
            producer.produce(args.topic, json.dumps(payload).encode())
            sent += 1
    producer.flush()
    print(f"Kafka: отправлено {sent} сообщений в {args.topic} (batch={batch})")


if __name__ == "__main__":
    main()
