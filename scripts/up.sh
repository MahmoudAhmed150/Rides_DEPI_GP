#!/usr/bin/env bash
# Build and start the whole stack, then wait until Postgres is healthy.
set -euo pipefail
cd "$(dirname "$0")/.."

[ -f .env ] || { echo "ERROR: .env not found. Run: cp .env.example .env"; exit 1; }

docker compose up -d --build

echo "Waiting for Postgres to become healthy..."
until [ "$(docker inspect -f '{{.State.Health.Status}}' "$(docker compose ps -q postgres)")" = "healthy" ]; do
  sleep 3
done

echo "Stack is up:"
echo "  Airflow   -> http://localhost:8080"
echo "  MinIO     -> http://localhost:9001"
echo "  Dashboard -> http://localhost:8501"
echo "  Postgres  -> localhost:5433"
