# 🚗 Rides Analytics — Batch Data Pipeline (Uber-style)

An end-to-end **batch data engineering project** that takes one year of ride-hailing bookings
from an operational **PostgreSQL** database, lands them in a **MinIO** data lake, refines them
through a **Medallion architecture (Bronze → Silver → Gold)** with **Apache Spark + Delta Lake**,
orchestrates everything with **Apache Airflow**, and serves the results in a **Streamlit** dashboard.
Everything runs locally inside **Docker** and fits on a laptop with **8 GB RAM**.

---

## Table of contents

1. Project overview
   - [Business problem](#11-business-problem)
   - [The data](#12-the-data)
   - [Architecture](#13-architecture)
   - [Tech stack and why](#14-tech-stack-and-why)
   - [Source database model](#15-source-database-model-postgresql)
   - [Bronze layer](#16-bronze-layer)
   - [Silver layer](#17-silver-layer)
   - [Gold layer](#18-gold-layer)
   - [Orchestration (Airflow DAG)](#19-orchestration-airflow-dag)
   - [Dashboard and KPIs](#110-dashboard-and-kpis)
   - [Idempotency](#111-idempotency--how-every-layer-can-be-safely-re-run)
   - [Data-quality findings](#112-data-quality-findings)
   - [Repository structure](#113-repository-structure)
   - [Screenshots](#114-screenshots)
2. [Quick start](#quick-start)

---

## 1.1 Business problem

A ride-hailing company (like Uber) keeps its bookings in an operational database. That database
is built for the app, not for analysis. Management wants answers to questions such as:

- How many bookings do we get, and how many actually turn into completed rides?
- **Who cancels more — customers or drivers — and why?**
- **Where and when do customers fail to find a driver?** (supply vs demand gaps)
- How much revenue does each vehicle type generate?
- How long do customers wait for a driver, and how are drivers rated?
- Which records look suspicious (zero distance with a fare, absurd price per km, ...)?

The pipeline moves the data out of the operational database every month, cleans it, models it
for analytics, and feeds a dashboard that answers those questions.

## 1.2 The data

- **Dataset:** *Uber Ride Analytics 2024* (Kaggle) — file `ncr_ride_bookings.csv`
  - Link: https://www.kaggle.com/datasets/yashdevladdha/uber-ride-analytics-dashboard
- **Size:** 150,000 bookings for the whole of 2024, in the NCR region (Delhi area), India.
- **Contents:** booking date/time, status, customer, vehicle type, pickup/drop location,
  driver arrival time (VTAT), trip time (CTAT), cancellation reasons, booking value, distance,
  driver/customer ratings, payment method.

| Booking status        | Rows   | Share |
|-----------------------|-------:|------:|
| Completed             | 93,000 | 62 %  |
| Cancelled by Driver   | 27,000 | 18 %  |
| No Driver Found       | 10,500 | 7 %   |
| Cancelled by Customer | 10,500 | 7 %   |
| Incomplete            |  9,000 | 6 %   |

Other facts: 176 locations, 7 vehicle types, 5 payment methods, ~148.8k distinct customers.

To make the project realistic, the flat CSV is **normalised into a relational source database**
(customers, locations, bookings, cancellations, ride details, payments), exactly like an app
database would look. The pipeline then extracts from that database — not from the CSV.

## 1.3 Architecture

![Architecture](docs/images/architecture.png)

Data flow in one sentence: **Postgres → (Spark) → Bronze → (Spark) → Silver → (Spark) → Gold → (deltalake) → Streamlit**,
with Airflow triggering the three Spark steps once per month.

## 1.4 Tech stack and why

| Component | Version | Role | Why this choice |
|-----------|---------|------|-----------------|
| Docker Desktop + Compose | latest | Runs every service in containers | One command to start everything; same setup on every machine |
| PostgreSQL | 16 (alpine) | Operational **source** database + Airflow metadata DB | Most common OLTP database; small image |
| MinIO | `pgsty/minio` | S3-compatible **data lake** (bucket `lake`) | Same API as AWS S3, runs locally for free |
| Apache Spark (PySpark) | 3.5.3, `local[2]` | Extract (JDBC) and all transformations | Industry standard for batch processing; local mode avoids a cluster to fit in 8 GB |
| Delta Lake | 3.2.1 | Table format for Silver and Gold | ACID writes, `MERGE` (upserts), schema enforcement, time travel |
| Apache Airflow | 2.10.5 (LocalExecutor) | Orchestration, scheduling, retries | De-facto standard orchestrator |
| Streamlit + Plotly | 1.40 / 5.24 | Dashboard | Python-only, fast to build, reads Delta directly via `deltalake` |

Design decisions made for an **8 GB laptop**:

- Spark runs **inside the Airflow container** in local mode (no separate master/worker containers).
- Airflow uses `LocalExecutor`, parallelism 2, one webserver worker, and the DAG allows **one run at a time**.
- Every container has a memory limit (Airflow 3.5 GB, Postgres 512 MB, MinIO 512 MB, dashboard 768 MB).
- The dashboard reads Delta with the lightweight Rust-based `deltalake` library — no Spark needed.

## 1.5 Source database model (PostgreSQL)

Database `rides_db`, schema `src` (created by `seed/01_schema.sql`):

| Table | Key | Content |
|-------|-----|---------|
| `customers` | `customer_id` | One row per customer |
| `locations` | `location_id` (serial) | 176 pickup/drop area names |
| `bookings` | `booking_id` | Every booking: timestamp, status, vehicle type, pickup/drop location, VTAT, CTAT |
| `cancellations` | `booking_id` | Who cancelled (`Customer` / `Driver` / `Incomplete`) and the reason |
| `ride_details` | `booking_id` | Distance, driver rating, customer rating (only rides that started) |
| `payments` | `booking_id` | Booking value and payment method (only rides that started) |

Every table has an `updated_at` column, and `bookings` is indexed on `booking_ts` so monthly extracts are fast.

`seed/load_source.py` reads the CSV, splits it into those tables and loads them. It first
`TRUNCATE`s all tables, so it can be re-run safely.

Important: the original `Booking ID` in the dataset is **not unique** (see findings), so the loader
creates a clean surrogate key `booking_id` (1…150,000) and keeps the original as `booking_code`.

## 1.6 Bronze layer

**Job:** `jobs/bronze_extract.py --month YYYY-MM`  **Format:** Parquet  **Path:** `s3a://lake/bronze/<table>/`

- Reads one month of `bookings` from Postgres over **JDBC** (filter on `booking_ts` between the first
  day of the month and the first day of next month), plus the matching rows of `cancellations`,
  `ride_details` and `payments` (joined to that month's bookings).
- `customers` and `locations` are small dimensions → a full snapshot is taken each run.
- Adds audit columns: `_ingested_at` (timestamp of the load) and `_batch_month`.
- Data is kept **as-is** (no cleaning) — Bronze is the raw, replayable copy of the source.
- Written partitioned by `booking_date` with **dynamic partition overwrite**: re-running a month
  replaces only that month's partitions.

## 1.7 Silver layer

**Job:** `jobs/silver_transform.py --month YYYY-MM`  **Format:** Delta  **Table:** `s3a://lake/silver/rides/`

One clean, wide row per booking. Steps:

1. **Deduplicate** — if a booking was ingested more than once, keep the latest copy (`row_number` over `_ingested_at desc`).
2. **Clean** — remove the stray `"` characters found in IDs, trim text, cast numbers.
3. **Join** — bookings + cancellations + ride details + payments + location names (broadcast join).
4. **Derive** columns:
   - `booking_date`, `booking_hour`, `day_of_week`, `is_weekend`
   - `outcome` ∈ {Completed, Customer Cancelled, Driver Cancelled, Incomplete, No Driver Found}
   - `is_completed`, `fare_per_km = booking_value / ride_distance_km`
5. **Data-quality flags** (rows are flagged, never deleted):

| Flag | Rule |
|------|------|
| `flag_bad_distance` | completed ride with missing or ≤ 0 distance |
| `flag_bad_value` | completed ride with missing or ≤ 0 booking value |
| `flag_fare_per_km_outlier` | fare per km < 2 or > 200 |
| `flag_bad_rating` | driver or customer rating outside 1–5 |
| `flag_slow_pickup` | driver arrival time (VTAT) > 60 min |
| `is_anomaly` | any of the above |

6. **Upsert** into the Delta table with `MERGE ON booking_id` (update if it exists, insert if new).
   The table is partitioned by `booking_date`.

## 1.8 Gold layer

**Job:** `jobs/gold_build.py`  **Format:** Delta  **Path:** `s3a://lake/gold/<table>/`

A **star schema** plus pre-aggregated KPI tables, rebuilt fully from Silver on every run
(the data is small, so a full rebuild is simpler and always correct):

| Table | Grain | Purpose |
|-------|-------|---------|
| `fact_bookings` | one row per booking (150,000) | Measures (value, distance, fare/km, VTAT, CTAT, ratings) + flags, keyed to the dimensions |
| `dim_date` | one row per day (366) | `date_key` (yyyyMMdd), year, quarter, month, day, weekday, weekend flag |
| `dim_location` | one row per area (176) | `location_key`, `location_name` (used for pickup and drop) |
| `agg_daily_kpis` | one row per day | Bookings, completed, cancellations, no-driver, revenue, averages, rates |
| `agg_location_hour` | pickup area × hour | Same KPIs — used for the supply/demand heat map |
| `agg_cancellation_reasons` | who × reason × vehicle | Cancellation counts |

KPI definitions used in Gold and the dashboard:

| KPI | Definition |
|-----|-----------|
| Total bookings | count of bookings |
| Completion rate | completed / total |
| Cancellation rate | (customer + driver cancellations) / total |
| No-driver rate | "No Driver Found" / total |
| Revenue | sum of booking value of **completed** rides |
| Average fare | average booking value of completed rides |
| Average fare per km | average of value / distance for completed rides |
| Average pickup wait | average VTAT (minutes) |
| Average driver rating | average driver rating |
| Anomalies | count of rows with `is_anomaly = 1` |

## 1.9 Orchestration (Airflow DAG)

File: `dags/rides_pipeline.py` — DAG id **`rides_pipeline`**

```
bronze_extract  ──►  silver_transform  ──►  gold_build
```

- `schedule="@monthly"`, `start_date=2024-01-01`, `end_date=2024-12-31`, `catchup=True`
  → Airflow creates **one run per month of 2024**; the month is passed to the jobs from the run's
  logical date (`{{ logical_date.strftime('%Y-%m') }}`).
- `max_active_runs=1` → only one Spark job at a time (memory safety on 8 GB).
- `retries=2`, `retry_delay=2 min` → transient failures (e.g. MinIO not ready) retry automatically.
- Tasks are plain `BashOperator`s that call `python -m jobs.<job>` inside the Airflow container,
  so the same jobs can also be run by hand or from `scripts/backfill.sh`.

## 1.10 Dashboard and KPIs

File: `dashboard/app.py` — http://localhost:8501

Reads the Gold Delta tables **directly from MinIO** with `deltalake` (cached for 10 minutes).

- **Sidebar filters:** date range, vehicle type.
- **KPI cards:** Bookings · Completion rate · Cancellation rate · Revenue · Avg driver rating.
- **Tabs:**
  1. *Overview* — bookings vs completed per day, outcome breakdown, revenue by vehicle type.
  2. *Demand & Supply* — heat map of the "No driver found" rate for the top 15 pickup areas by hour;
     bookings per hour coloured by average driver arrival time.
  3. *Cancellations* — who cancels (customer vs driver vs incomplete) and the top reasons.
  4. *Anomalies* — how many rows each data-quality rule flagged, plus a table of flagged rows.

## 1.11 Idempotency — how every layer can be safely re-run

Running the same month twice must give the same result, never duplicates:

| Step | Technique |
|------|-----------|
| Source load | `TRUNCATE … RESTART IDENTITY CASCADE` before loading |
| Bronze | Spark **dynamic partition overwrite** — only that month's `booking_date` partitions are replaced |
| Silver | Delta **`MERGE` on `booking_id`** + "latest copy wins" deduplication |
| Gold | Full rebuild with Delta **overwrite** |
| Airflow | Each run is bound to one month, so clearing/re-running a run repeats exactly that month |

## 1.12 Data-quality findings

Things discovered while profiling the dataset (`seed/explore.py`) and how they were handled:

- **Booking ID is not unique** — 150,000 rows but only 148,767 distinct IDs; different bookings share an ID.
  → A new surrogate key `booking_id` was created; the original is kept as `booking_code`.
- **IDs contain literal quote characters** (`"CNR…"`) → removed in Silver.
- **Nulls are structural, not errors:** value, distance and payment exist only for Completed and
  Incomplete rides; ratings only for Completed rides; cancellation reasons only for cancelled rides.
  → The source model splits these into separate tables, so nulls disappear at the source level.
- **What the dataset does not have:** no surge pricing, no driver ID, no GPS coordinates.
  → Driver-level and map-based analysis are out of scope; pickup *areas* are used instead.
- Suspicious values (zero distance, extreme fare per km, very long pickup waits) are **flagged, not deleted**,
  so analysts can decide what to exclude.

## 1.13 Repository structure

```
Rides_DEPI_GP/
├── .env.example              # template for secrets → copy to .env
├── .gitignore / .gitattributes
├── docker-compose.yml        # postgres · minio · airflow · dashboard
├── docker/
│   ├── Dockerfile            # Airflow 2.10.5 + Java 17 + PySpark + Delta + S3/Postgres jars
│   ├── requirements.txt      # pyspark, delta-spark
│   ├── entrypoint.sh         # db migrate → create admin user → scheduler + webserver
│   └── streamlit/Dockerfile  # dashboard image
├── data/                     # put ncr_ride_bookings.csv here (not pushed to GitHub)
├── init/00_init.sql          # creates databases "airflow" and "rides_db" on first start
├── seed/
│   ├── explore.py            # data profiling of the CSV
│   ├── 01_schema.sql         # source schema "src"
│   ├── load_source.py        # CSV → Postgres source tables
│   └── requirements.txt      # Python packages needed on your machine to run the loader
├── jobs/
│   ├── common/spark_session.py   # Spark session (S3A + Delta config) and lake paths
│   ├── bronze_extract.py
│   ├── silver_transform.py
│   └── gold_build.py
├── dags/rides_pipeline.py    # Airflow DAG
├── docs/images/              # architecture diagram + screenshots
├── dashboard/
│   ├── app.py                # Streamlit app
│   └── requirements.txt
└── scripts/
    ├── up.sh                 # build + start the stack
    ├── seed.sh               # create schema + load the CSV
    ├── backfill.sh           # run the whole year without Airflow
    └── check_gold.sh         # smoke test on Gold row counts
```

## 1.14 Screenshots

**Airflow — DAG `rides_pipeline`: bronze_extract → silver_transform → gold_build**

![Airflow DAG grid](docs/images/airflow_dag.png)

**MinIO — the `lake` bucket with the Bronze, Silver and Gold layers**

![MinIO lake bucket](docs/images/minio_lake.png)

---

## Quick start

Requirements: Docker Desktop, Python 3.8+, 8 GB RAM.

```bash
git clone https://github.com/MahmoudAhmed150/Rides_DEPI_GP.git
cd Rides_DEPI_GP
cp .env.example .env
# download ncr_ride_bookings.csv from Kaggle into data/
docker compose up -d --build
# MinIO console (localhost:9001): create a bucket named "lake"
pip install -r seed/requirements.txt
./scripts/seed.sh        # source schema + load the CSV into Postgres
./scripts/backfill.sh    # or unpause the "rides_pipeline" DAG in Airflow
./scripts/check_gold.sh  # smoke test
```

| Service | URL |
|---------|-----|
| Airflow | http://localhost:8080 |
| MinIO console | http://localhost:9001 |
| Dashboard | http://localhost:8501 |
| Postgres | localhost:5433 |