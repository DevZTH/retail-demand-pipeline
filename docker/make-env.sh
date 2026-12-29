#!/bin/sh
# Создаёт .env из .env.example, подставляя случайные секреты.
set -eu
cd "$(dirname "$0")/.."
[ ! -e .env ] || { echo ".env уже есть, не трогаю"; exit 0; }
umask 077
while IFS= read -r line; do
    case $line in
        *=GENERATE_FERNET) echo "${line%%=*}=$(openssl rand -base64 32 | tr '+/' '-_')" ;;
        *=GENERATE)        echo "${line%%=*}=$(openssl rand -hex 24)" ;;
        *)                 echo "$line" ;;
    esac
done < .env.example > .env
echo "Создан .env"
