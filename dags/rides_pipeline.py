from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

MONTH = "{{ logical_date.strftime('%Y-%m') }}"
RUN = "cd /opt/airflow && python -m "

default_args = {
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="rides_pipeline",
    description="Uber-style rides: Postgres -> MinIO medallion (Bronze/Silver/Gold)",
    start_date=datetime(2024, 1, 1),
    end_date=datetime(2024, 12, 31),   # the dataset covers 2024
    schedule="@monthly",
    catchup=True,                      # one run per month of 2024
    max_active_runs=1,                 # one Spark job at a time (8 GB RAM)
    default_args=default_args,
    tags=["rides", "batch", "medallion"],
) as dag:
    bronze = BashOperator(task_id="bronze_extract", bash_command=f"{RUN}jobs.bronze_extract --month {MONTH}")
    silver = BashOperator(task_id="silver_transform", bash_command=f"{RUN}jobs.silver_transform --month {MONTH}")
    gold = BashOperator(task_id="gold_build", bash_command=f"{RUN}jobs.gold_build")

    bronze >> silver >> gold
