#!/bin/sh
# Веб-интерфейс и API Airflow; пароль admin берётся из окружения.
set -eu
umask 077
printf '{"admin": "%s"}\n' "$AIRFLOW_ADMIN_PASSWORD" > "$AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE"
umask 022
exec airflow api-server --port 8080 --workers 1
