.PHONY: env build up down check
SERVICES := db kafka api spark-master airflow-api

env:
	@docker/make-env.sh

# По одному: без buildx параллельная сборка не делит кэш и повторяла бы базу
build: env
	@for s in $(SERVICES); do docker compose build $$s || exit 1; done

up: build
	docker compose up -d --no-build --wait

down:
	docker compose down

# Прогоняет DAG, который проверяет PostgreSQL, Kafka и Spark из Airflow
check:
	docker compose exec -T airflow-scheduler airflow dags test infra_check
