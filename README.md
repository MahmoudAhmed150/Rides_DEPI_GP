# 🚗 Rides Analytics — Batch Data Pipeline (Uber-style)

An end-to-end **batch data engineering project** that takes one year of ride-hailing bookings
from an operational **PostgreSQL** database, lands them in a **MinIO** data lake, refines them
through a **Medallion architecture (Bronze → Silver → Gold)** with **Apache Spark + Delta Lake**,
orchestrates everything with **Apache Airflow**, and serves the results in a **Streamlit** dashboard.
Everything runs locally inside **Docker** and fits on a laptop with **8 GB RAM**.

---

## Table of contents

1. [Part 1 — The project explained](#part-1--the-project-explained)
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
2. [Part 2 — Run it on your machine (step by step)](#part-2--run-it-on-your-machine-step-by-step)
3. [Troubleshooting](#troubleshooting)

---

# Part 1 — The project explained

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

**Airflow — DAG `rides_pipeline`, one green run per month**

![Airflow DAG grid](docs/images/airflow_grid.png)

**MinIO — the `lake` bucket with the Bronze, Silver and Gold layers**

![MinIO lake bucket](docs/images/minio_lake.png)

---

# Part 2 — Run it on your machine (step by step)

> Written for **Windows 10/11**. On macOS/Linux the steps are the same, just use the normal terminal
> instead of PowerShell / Git Bash.
>
> Total time: about **45–60 minutes** the first time (most of it is downloads and the Docker build).

## Step 0 — What your machine needs

- Windows 10 (21H2+) or Windows 11, 64-bit.
- **At least 8 GB RAM** (16 GB is more comfortable).
- **At least 20 GB free disk space** on the drive where Docker stores its data.
- Virtualization enabled in BIOS (it usually is; Task Manager → Performance → CPU → "Virtualization: Enabled").
- Internet connection (≈ 3–4 GB of downloads the first time).

## Step 1 — Install the tools

Install these four programs (accept the defaults unless noted):

1. **Git for Windows** — https://git-scm.com/download/win
   This also installs **Git Bash**, which we use to run the `.sh` scripts.
   Check in PowerShell:
   ```powershell
   git --version
   ```

2. **Docker Desktop** — https://www.docker.com/products/docker-desktop/
   - During setup keep **"Use WSL 2 instead of Hyper-V"** ticked.
   - Restart the PC when asked. If Windows asks you to install/update WSL, run in PowerShell
     (as Administrator): `wsl --update`, then restart.
   - Open Docker Desktop and wait until it says **"Engine running"** (green, bottom-left).
   - If your C: drive is small: Docker Desktop → Settings → Resources → Advanced →
     **Disk image location** → choose a folder on another drive (e.g. `D:\DockerData`) → Apply & restart.
   Check:
   ```powershell
   docker --version
   docker compose version
   ```

3. **Python 3.8 – 3.12** — https://www.python.org/downloads/
   - On the first installer screen **tick "Add python.exe to PATH"**.
   Check:
   ```powershell
   python --version
   ```

4. *(Optional)* **Visual Studio Code** — https://code.visualstudio.com/ to read/edit the files.

## Step 2 — Download the project from GitHub

Open **PowerShell**, go to the drive where you want the project, and clone it:

```powershell
cd D:\
git clone https://github.com/<github-user>/<repo-name>.git Rides_DEPI_GP
cd D:\Rides_DEPI_GP
```

(Replace `<github-user>/<repo-name>` with the real repository address shown on the GitHub page → green **Code** button.)

## Step 3 — Create the `.env` file (passwords)

The real `.env` is never pushed to GitHub. Create yours from the template:

```powershell
copy .env.example .env
```

You can keep the default values. The file contains:

```
POSTGRES_USER=rides
POSTGRES_PASSWORD=rides
MINIO_ROOT_USER=minioadmin
MINIO_ROOT_PASSWORD=minioadmin123
AIRFLOW_ADMIN_USER=admin
AIRFLOW_ADMIN_PASSWORD=admin
```

> MinIO requires a password of at least 8 characters.

## Step 4 — Download the dataset

1. Open https://www.kaggle.com/datasets/yashdevladdha/uber-ride-analytics-dashboard
   (sign in to Kaggle — a free account is enough).
2. Click **Download**, unzip it, create a folder named **`data`** inside the project, and copy **`ncr_ride_bookings.csv`** into it:
   ```
   D:\Rides_DEPI_GP\data\ncr_ride_bookings.csv
   ```

## Step 5 — Start the stack

In PowerShell, inside the project folder:

```powershell
docker compose up -d --build
```

- The **first build takes 10–20 minutes** (it downloads Airflow, Java and about 280 MB of Spark jars).
  Long silent pauses during `curl` are normal.
- When it finishes, check that all four containers are running:
  ```powershell
  docker compose ps
  ```
  You should see `postgres` (healthy), `minio`, `airflow`, `dashboard` with status **Up / running**.

*(Alternative from Git Bash: `./scripts/up.sh` does the same and waits for Postgres.)*

Port map:

| Service | Address | Login |
|---------|---------|-------|
| Airflow UI | http://localhost:8080 | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` from `.env` |
| MinIO console | http://localhost:9001 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |
| Dashboard | http://localhost:8501 | — |
| Postgres (from your PC) | `localhost:5433`, db `rides_db` | `POSTGRES_USER` / `POSTGRES_PASSWORD` |

> Postgres is exposed on **5433** (not 5432) on purpose, so it does not clash with a Postgres
> that may already be installed on Windows. Inside Docker the services still talk to `postgres:5432`.

Airflow needs about 1–2 minutes after the container starts before http://localhost:8080 opens.

## Step 6 — Create the data-lake bucket in MinIO

1. Open http://localhost:9001 and log in with the MinIO user/password from `.env`.
2. Go to **Buckets → Create Bucket**.
3. Name it exactly **`lake`**. Leave Versioning, Object Locking, Quota and Retention **off**.
4. Click **Create Bucket**.

## Step 7 — Load the source database

**7.1 Install the loader's Python packages on your PC (once):**

```powershell
python -m pip install -r seed\requirements.txt
```

**7.2 Create the source tables inside the Postgres container:**

```powershell
docker compose cp seed/01_schema.sql postgres:/tmp/01_schema.sql
docker compose exec postgres psql -U rides -d rides_db -f /tmp/01_schema.sql
```

(If you changed `POSTGRES_USER` in `.env`, use that name instead of `rides`.)

**7.3 Load the CSV into the tables:**

```powershell
python seed\load_source.py
```

Expected row counts at the end:

| Table | Rows |
|-------|-----:|
| bookings | 150,000 |
| customers | 148,788 |
| locations | 176 |
| cancellations | 46,500 |
| ride_details | 102,000 |
| payments | 102,000 |

*(Alternative from Git Bash: `./scripts/seed.sh` runs 7.2 and 7.3 together.)*

## Step 8 — Run the pipeline

Choose **one** of the two options.

### Option A — With Airflow (recommended for the demo)

1. Open http://localhost:8080 and log in.
2. Find the DAG **`rides_pipeline`**.
3. Switch the toggle on the left to **On (unpause)**.
4. Airflow starts **12 runs, one per month of 2024**, one after the other
   (`bronze_extract → silver_transform → gold_build`). The whole year takes about **20–30 minutes**.
5. Click the DAG name → **Grid** view to watch the tasks turn green. Click a task → **Logs** to see its output.

### Option B — From the terminal (faster, no Airflow)

From **Git Bash** in the project folder:

```bash
./scripts/backfill.sh
```

or the same thing from **PowerShell** (note the **single quotes** — with double quotes PowerShell
would replace `$m` with an empty value):

```powershell
docker compose exec airflow bash -c 'for m in 01 02 03 04 05 06 07 08 09 10 11 12; do python -m jobs.bronze_extract --month 2024-$m && python -m jobs.silver_transform --month 2024-$m || exit 1; done && python -m jobs.gold_build'
```

Takes about 10–15 minutes. At the end you should see `gold.fact_bookings: 150000 rows`.

## Step 9 — Check the results

- **MinIO console** → bucket `lake` → you should see folders `bronze/`, `silver/`, `gold/`
  (Gold contains 6 tables).
- **Smoke test** (Git Bash):
  ```bash
  ./scripts/check_gold.sh
  ```
  It prints the row count of each Gold table and ends with `OK: Gold looks good`.

## Step 10 — Open the dashboard

Go to **http://localhost:8501**. The first load takes up to a minute (it reads 150k rows from MinIO);
after that it is cached for 10 minutes.

If you ran the pipeline after the dashboard was already open, wait 10 minutes or restart it:
```powershell
docker compose restart dashboard
```

## Step 11 — Stop / start again later

```powershell
docker compose stop        # stop everything, keep all data
docker compose start       # start again
docker compose down        # remove the containers, keep the data volumes
docker compose down -v     # remove EVERYTHING including the data (start from zero)
```

After `down -v` you must repeat Steps 5–8.

---

## Troubleshooting

| Problem | Cause → Fix |
|---------|-------------|
| `password authentication failed` when running `load_source.py` | A Windows Postgres is answering on 5432. The project uses **5433** — make sure `load_source.py` points to `localhost:5433` and `.env` values match. |
| `NoSuchBucket` in Bronze | The `lake` bucket was not created → Step 6. |
| `Invalid isoformat string: '2024- -01'` | You ran the backfill from PowerShell with **double quotes**. Use the single-quoted command from Step 8. |
| `services.airflow additional properties 'dashboard' not allowed` | Wrong indentation in `docker-compose.yml`: every service name must start with exactly 2 spaces (spaces, not tabs). |
| `pull access denied for minio/minio` | The official MinIO images were removed from Docker Hub; the project uses `pgsty/minio`. Pull the latest version of this repo. |
| Docker Desktop crashes / `SIGBUS` / "not enough space" | The disk with the Docker image is full → Settings → Resources → Advanced → move **Disk image location** to a drive with space. |
| `/entrypoint-custom.sh: no such file` or `\r: command not found` | `entrypoint.sh` got Windows line endings. In VS Code open the file, click **CRLF** in the bottom bar → **LF**, save, then `docker compose up -d --build airflow`. |
| Spark job killed / container restarts / very slow | Not enough memory for Docker. Close other programs; on Windows create `C:\Users\<you>\.wslconfig` with `[wsl2]` and `memory=6GB`, then run `wsl --shutdown` and restart Docker Desktop. |
| `pip install psycopg2-binary` fails to build | Use a pinned wheel: `python -m pip install "psycopg2-binary==2.9.9"`. |
| `ModuleNotFoundError: jobs` / `KeyError: SRC_JDBC_URL` | The `airflow` service in `docker-compose.yml` is missing its `volumes` (`./jobs:/opt/airflow/jobs`) or `environment` block — compare with the repo version. |
| Dashboard page does not open | `docker compose ps` (is it running?) and `docker compose logs dashboard --tail 40` (what is the error?). If Gold is empty, run Step 8 first. |
| `ps: command not found` in Airflow logs | Harmless warning, ignore it. |