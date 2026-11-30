#!/usr/bin/env bash
# Smoke test: print the row count of every Gold table and fail if the fact table is wrong.
set -euo pipefail
cd "$(dirname "$0")/.."
EXPECTED=150000

docker compose exec -T -e EXPECTED="$EXPECTED" dashboard python - <<'PY'
import os, sys
from deltalake import DeltaTable

opts = {
    "AWS_ENDPOINT_URL": os.environ["S3_ENDPOINT"],
    "AWS_ACCESS_KEY_ID": os.environ["S3_ACCESS_KEY"],
    "AWS_SECRET_ACCESS_KEY": os.environ["S3_SECRET_KEY"],
    "AWS_REGION": "us-east-1",
    "AWS_ALLOW_HTTP": "true",
}
tables = ["dim_date", "dim_location", "fact_bookings",
          "agg_daily_kpis", "agg_location_hour", "agg_cancellation_reasons"]
counts = {}
for t in tables:
    counts[t] = len(DeltaTable(f"s3://lake/gold/{t}", storage_options=opts).to_pyarrow_table())
    print(f"gold.{t}: {counts[t]} rows")

expected = int(os.environ["EXPECTED"])
if counts["fact_bookings"] != expected:
    sys.exit(f"FAIL: fact_bookings has {counts['fact_bookings']} rows, expected {expected}")
print("OK: Gold looks good")
PY
