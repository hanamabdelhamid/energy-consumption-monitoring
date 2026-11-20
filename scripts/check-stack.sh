#!/usr/bin/env bash
set -euo pipefail

echo "== Docker Compose services =="
docker compose ps

echo "== Kafka topics =="
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --list

echo "== PostgreSQL tables =="
docker compose exec -T postgres sh -lc 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "\\dt"'
