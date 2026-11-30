#!/usr/bin/env bash
# Create the source schema in Postgres and load the Kaggle CSV into it (safe to re-run).
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; source .env; set +a

[ -f seed/ncr_ride_bookings.csv ] || { echo "ERROR: put ncr_ride_bookings.csv inside seed/"; exit 1; }

docker compose cp seed/01_schema.sql postgres:/tmp/01_schema.sql
docker compose exec -T postgres psql -U "$POSTGRES_USER" -d rides_db -f /tmp/01_schema.sql

python seed/load_source.py
