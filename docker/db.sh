#!/bin/sh
# Запуск PostgreSQL; при пустом томе создаёт кластер, базу проекта и базу Airflow.
set -eu

PGDATA=/var/lib/postgresql/17
if [ ! -s "$PGDATA/PG_VERSION" ]; then
    # Готовим во временном каталоге: сбой не оставит наполовину созданный кластер
    tmp="$PGDATA.init"
    rm -rf "$tmp"
    pw=$(mktemp)
    printf '%s\n' "$POSTGRES_PASSWORD" > "$pw"
    initdb -D "$tmp" -U "$POSTGRES_USER" --pwfile="$pw" --encoding=UTF8 \
        --locale=C.UTF-8 --auth-local=trust --auth-host=scram-sha-256
    rm -f "$pw"
    echo "host all all all scram-sha-256" >> "$tmp/pg_hba.conf"
    # В однопользовательском режиме каждая строка — отдельная команда
    postgres --single -D "$tmp" postgres <<SQL
CREATE DATABASE "$POSTGRES_DB"
CREATE ROLE airflow LOGIN PASSWORD '$AIRFLOW_DB_PASSWORD'
CREATE DATABASE airflow OWNER airflow
SQL
    mv "$tmp" "$PGDATA"
fi

exec postgres -D "$PGDATA" -c listen_addresses='*' -c jit=off
