#!/bin/sh
# Запуск Kafka (KRaft, один узел); при пустом томе форматирует хранилище.
set -eu
conf=/srv/docker/kafka.properties
if [ ! -f /var/lib/kafka/data/meta.properties ]; then
    kafka-storage.sh format -t "$(kafka-storage.sh random-uuid)" -c "$conf"
fi
exec kafka-server-start.sh "$conf"
