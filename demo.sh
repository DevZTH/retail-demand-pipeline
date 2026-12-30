#!/usr/bin/env bash
# Сценарий из спецификации: контрольный заказ 24 -> повтор 24 ->
# исправленный остаток -> сбой перед публикацией (остаётся 24) -> пересчёт (12).
set -euo pipefail
cd "$(dirname "$0")"

END_DATE=${END_DATE:-2025-06-30}
STORES=${STORES:-10}
SKUS=${SKUS:-100}
SEED=${SEED:-42}
D=$(python3 -c "from datetime import date, timedelta; print(date.fromisoformat('$END_DATE') + timedelta(days=1))")

run() { docker compose run -T --rm api "$@"; }
kafka_cli() { docker compose exec -T kafka "$@"; }
P=/srv/app
API=http://localhost:8000

# Топик переживает между прогонами: чистим, иначе consumer видит старые сообщения
kafka_cli kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic sales_events 2>/dev/null || true
sleep 3
kafka_cli kafka-topics.sh --bootstrap-server localhost:9092 --create --topic sales_events --partitions 1

echo "== 1. Данные и контрольный набор =="
run python $P/generator.py --seed $SEED --end-date $END_DATE --stores $STORES --skus $SKUS --out /srv/exports
run python $P/pipeline.py init --reset
run python $P/pipeline.py load --kind rules --file /srv/exports/rules.csv
run python $P/pipeline.py load --kind closures --file /srv/exports/closures.csv
run python $P/pipeline.py load --kind inventory --file /srv/exports/inventory.csv
run python $P/producer.py --sales /srv/exports/sales.csv --topic sales_events
run python $P/consumer.py --topic sales_events --idle 5
run python $P/pipeline.py validate
run python $P/pipeline.py compute --business-date "$D"
run python $P/pipeline.py publish --business-date "$D"

echo "== Контрольный заказ (ожидалось 24 пачки) =="
curl -fsS "$API/recommendation?store_id=17&sku=COFFEE&date=$D"; echo

echo "== 2. Повторная загрузка контрольных чеков =="
run python $P/producer.py --sales /srv/exports/sales.csv --topic sales_events --replay-control
run python $P/consumer.py --topic sales_events --idle 5
run python $P/pipeline.py validate
run python $P/pipeline.py compute --business-date "$D"
run python $P/pipeline.py publish --business-date "$D"
echo "Заказ должен остаться 24:"
curl -fsS "$API/recommendation?store_id=17&sku=COFFEE&date=$D"; echo
echo "Счётчик дублей:"
curl -fsS "$API/runs?limit=2"; echo

echo "== 3. Исправленный снимок остатков и сбой перед публикацией =="
run python $P/pipeline.py load --kind inventory --file /srv/exports/control_inventory_fix.csv
run python $P/pipeline.py validate
run python $P/pipeline.py compute --business-date "$D" --fail-before-publish || true
echo "API всё ещё показывает предыдущую версию (24):"
curl -fsS "$API/recommendation?store_id=17&sku=COFFEE&date=$D"; echo
run python $P/pipeline.py compute --business-date "$D"
run python $P/pipeline.py publish --business-date "$D"
echo "Новая версия (ожидалось 12 пачек):"
curl -fsS "$API/recommendation?store_id=17&sku=COFFEE&date=$D"; echo
echo "Обе версии и причина изменения:"
curl -fsS "$API/versions?store_id=17&sku=COFFEE&date=$D"; echo