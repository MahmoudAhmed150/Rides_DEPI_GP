#!/usr/bin/env bash
# Run Bronze + Silver for every month of 2024, then rebuild Gold (without Airflow).
set -euo pipefail
cd "$(dirname "$0")/.."

docker compose exec -T airflow bash -c '
  set -e
  cd /opt/airflow
  for m in 01 02 03 04 05 06 07 08 09 10 11 12; do
    python -m jobs.bronze_extract   --month 2024-$m
    python -m jobs.silver_transform --month 2024-$m
  done
  python -m jobs.gold_build
'
