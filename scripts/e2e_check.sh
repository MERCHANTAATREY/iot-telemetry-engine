#!/usr/bin/env bash
# End-to-end check: API -> Kafka -> worker -> PostgreSQL
set -euo pipefail
cd "$(dirname "$0")/.."
[ -f .env ] || cp .env.example .env

docker compose up -d --build
trap 'docker compose logs --tail=50 sandbox-worker' ERR

count() {
  docker compose exec -T postgres-db psql -U telemetry_user -d telemetry_db -tAc \
    "SELECT (SELECT COUNT(*) FROM validated_telemetry) + (SELECT COUNT(*) FROM telemetry_anomalies);"
}

for _ in $(seq 60); do curl -fs http://127.0.0.1:8000/health >/dev/null && break; sleep 2; done
before=$(count)
SIM_TOTAL_EVENTS=20 python3 simulator/load_generator.py

for _ in $(seq 90); do
  added=$(( $(count) - before ))
  if [ "$added" -ge 20 ]; then echo "PASS: $added events stored"; exit 0; fi
  sleep 2
done
echo "FAIL: only $added of 20 events stored"
docker compose logs --tail=50 sandbox-worker
exit 1
