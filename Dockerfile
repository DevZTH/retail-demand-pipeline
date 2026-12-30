# Образы проекта наращиваются ступенями от одной базы: в каждом только нужное
# его задаче, а общие слои хранятся на диске один раз.
#
#   base (Debian) ─┬─ db                    PostgreSQL
#                  └─ python ─┬─ api
#                             └─ java ─┬─ kafka
#                                      └─ spark-packages ─┬─ spark
#                                                         └─ airflow
#
# Python в kafka лишний, но иначе слой Java пришлось бы хранить дважды.
# В airflow есть PySpark, потому что ему нужен spark-submit.
# Установка и очистка всегда в одном RUN, иначе удалённое останется в слое.
# UID зафиксированы, чтобы пересборка не сломала права на томах.

FROM debian:trixie-slim AS base
ENV LANG=C.UTF-8
WORKDIR /srv

# ---------- PostgreSQL ----------
FROM base AS db
ENV PATH=/usr/lib/postgresql/17/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
# LLVM нужен только для JIT (~130 МБ), JIT отключён в docker/db.sh
RUN set -eux; \
    export DEBIAN_FRONTEND=noninteractive; \
    groupadd -r -g 999 postgres; \
    useradd -r -u 999 -g postgres -d /var/lib/postgresql -s /bin/sh postgres; \
    mkdir -p /etc/postgresql-common/createcluster.d; \
    echo 'create_main_cluster = false' > /etc/postgresql-common/createcluster.d/docker.conf; \
    apt-get update; \
    apt-get install -y --no-install-recommends postgresql-17; \
    rm -rf /usr/lib/postgresql/17/lib/llvmjit* /usr/lib/postgresql/17/lib/bitcode \
        /usr/lib/*/libLLVM* /usr/lib/*/libz3.so* /usr/lib/llvm-19 \
        /var/lib/apt/lists/* /var/cache/apt/* /var/log/apt /var/log/dpkg.log; \
    install -d -o postgres -g postgres -m 700 /var/lib/postgresql; \
    install -d -o postgres -g postgres -m 755 /var/run/postgresql
COPY docker/db.sh /srv/docker/
USER postgres
CMD ["docker/db.sh"]

# ---------- Python и библиотеки проекта ----------
FROM base AS python
ENV PATH=/opt/venv/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin \
    PYTHONUNBUFFERED=1
COPY requirements.txt /srv/
RUN set -eux; \
    export DEBIAN_FRONTEND=noninteractive; \
    groupadd -g 10001 app; \
    useradd -m -u 10001 -g app -s /bin/bash app; \
    apt-get update; \
    apt-get install -y --no-install-recommends ca-certificates curl python3 python3-venv; \
    python3 -m venv /opt/venv; \
    pip install --no-cache-dir --only-binary=:all: -r /srv/requirements.txt; \
    rm -rf /var/lib/apt/lists/* /var/cache/apt/* /var/log/apt /var/log/dpkg.log

# ---------- API ----------
FROM python AS api
COPY app /srv/app
RUN install -d -o app -g app /srv/exports
USER app
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]

# ---------- Java ----------
FROM python AS java
RUN set -eux; \
    export DEBIAN_FRONTEND=noninteractive; \
    mkdir -p /usr/share/man/man1; \
    apt-get update; \
    apt-get install -y --no-install-recommends openjdk-21-jre-headless; \
    rm -rf /var/lib/apt/lists/* /var/cache/apt/* /var/log/apt /var/log/dpkg.log

# ---------- Kafka ----------
FROM java AS kafka
ENV PATH=/opt/kafka/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
ARG KAFKA_VERSION=4.4.0
ARG KAFKA_SHA512=f5ceba8a265ab6bb2d68362b1f6859a95e15d60ef92ba83b43fdf065b557dc18e98d6383c15b9977320e25b3a2c8b6f11decb17b0fa6c0f163423793a0eb95cb
# С dlcdn старые версии убирают, поэтому запасной адрес — архив Apache
RUN set -eux; \
    f="kafka_2.13-$KAFKA_VERSION.tgz"; \
    curl -fsSL -o /tmp/kafka.tgz "https://dlcdn.apache.org/kafka/$KAFKA_VERSION/$f" \
        || curl -fsSL -o /tmp/kafka.tgz "https://archive.apache.org/dist/kafka/$KAFKA_VERSION/$f"; \
    echo "$KAFKA_SHA512  /tmp/kafka.tgz" | sha512sum -c -; \
    mkdir /opt/kafka; \
    tar -xzf /tmp/kafka.tgz -C /opt/kafka --strip-components=1 --no-same-owner; \
    rm -rf /tmp/kafka.tgz /opt/kafka/site-docs /opt/kafka/bin/windows; \
    install -d -o app -g app /var/lib/kafka
COPY docker/kafka.sh docker/kafka.properties /srv/docker/
USER app
CMD ["docker/kafka.sh"]

# ---------- Spark: пакет pyspark содержит полный дистрибутив ----------
FROM java AS spark-packages
ARG PYSPARK_VERSION=4.3.0
ARG PGJDBC_VERSION=42.7.15
ARG PGJDBC_SHA256=9776fca62dfc84f312d5c1aff9791f6f3cf56d518a8eca4a3a8dca7a95ef8881
RUN set -eux; \
    pip install --no-cache-dir "pyspark==$PYSPARK_VERSION"; \
    jars=$(python -c 'import pyspark, os; print(os.path.join(pyspark.__path__[0], "jars"))'); \
    curl -fsSL -o "$jars/postgresql.jar" \
        "https://repo1.maven.org/maven2/org/postgresql/postgresql/$PGJDBC_VERSION/postgresql-$PGJDBC_VERSION.jar"; \
    echo "$PGJDBC_SHA256  $jars/postgresql.jar" | sha256sum -c -

FROM spark-packages AS spark
COPY app /srv/app
USER app

# ---------- Airflow: отдельный venv, его зависимости не смешиваются с проектом ----------
FROM spark-packages AS airflow
ARG AIRFLOW_VERSION=3.4.1
RUN set -eux; \
    python3 -m venv /opt/airflow; \
    /opt/airflow/bin/pip install --no-cache-dir "apache-airflow[postgres]==$AIRFLOW_VERSION" \
        --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-$AIRFLOW_VERSION/constraints-3.13.txt"; \
    ln -s /opt/airflow/bin/airflow /usr/local/bin/airflow; \
    install -d -o app -g app /var/lib/airflow /var/lib/airflow/logs /srv/exports
COPY . /srv/
USER app
