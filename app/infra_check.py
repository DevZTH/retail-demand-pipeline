"""Проверка связи с PostgreSQL, Kafka и Spark: python infra_check.py <имя>."""

import os
import sys
import uuid


def postgres() -> None:
    import psycopg

    with psycopg.connect(connect_timeout=5) as conn:
        print(conn.execute("SELECT version()").fetchone()[0])


def kafka() -> None:
    from confluent_kafka import Consumer, Producer

    servers = {"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"]}
    marker = uuid.uuid4().hex.encode()
    producer = Producer(servers)
    producer.produce("infra-check", marker)
    if producer.flush(20):
        sys.exit("Kafka: сообщение не доставлено")

    consumer = Consumer(
        servers
        | {
            "group.id": f"infra-check-{marker.decode()}",
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe(["infra-check"])
    try:
        for _ in range(30):
            message = consumer.poll(1)
            if message and not message.error() and message.value() == marker:
                print("Kafka: сообщение записано и прочитано")
                return
    finally:
        consumer.close()
    sys.exit("Kafka: сообщение не прочитано")


def spark() -> None:
    from pyspark.sql import SparkSession

    env = os.environ
    session = SparkSession.builder.appName("infra-check").getOrCreate()
    try:
        # Читает исполнитель на spark-worker, строки идут через Python.
        rows = (
            session.read.format("jdbc")
            .option(
                "url",
                f"jdbc:postgresql://{env['PGHOST']}:{env['PGPORT']}"
                f"/{env['PGDATABASE']}",
            )
            .option("user", env["PGUSER"])
            .option("password", env["PGPASSWORD"])
            .option("query", "SELECT g AS n FROM generate_series(1, 1000) g")
            .load()
        )
        total = rows.rdd.map(lambda row: row.n).sum()
        if total != 500500:
            sys.exit(f"Spark: сумма {total}, ожидалось 500500")
        print(f"Spark: {session.sparkContext.master}, сумма {total}")
    finally:
        session.stop()


if __name__ == "__main__":
    {"postgres": postgres, "kafka": kafka, "spark": spark}[sys.argv[1]]()
