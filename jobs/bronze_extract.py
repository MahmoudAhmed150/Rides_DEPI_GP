import argparse
import os
from datetime import date, timedelta

from pyspark.sql import functions as F

from jobs.common.spark_session import get_spark, lake_path

JDBC_URL = os.environ["SRC_JDBC_URL"]
PROPS = {
    "user": os.environ["SRC_DB_USER"],
    "password": os.environ["SRC_DB_PASSWORD"],
    "driver": "org.postgresql.Driver",
}
CHILD_TABLES = ["cancellations", "ride_details", "payments"]
DIM_TABLES = ["customers", "locations"]


def month_bounds(month: str) -> tuple[date, date]:
    start = date.fromisoformat(f"{month}-01")
    end = (start.replace(day=28) + timedelta(days=4)).replace(day=1)
    return start, end


def read_sql(spark, sql: str):
    return spark.read.jdbc(JDBC_URL, f"({sql}) AS t", properties=PROPS)


def add_audit_cols(df, month: str):
    return df.withColumn("_ingested_at", F.current_timestamp()).withColumn("_batch_month", F.lit(month))


def main(month: str) -> None:
    spark = get_spark(f"bronze_{month}")
    start, end = month_bounds(month)
    window = f"b.booking_ts >= '{start}' AND b.booking_ts < '{end}'"

    queries = {"bookings": f"SELECT b.*, b.booking_ts::date AS booking_date FROM src.bookings b WHERE {window}"}
    for t in CHILD_TABLES:
        queries[t] = (
            f"SELECT x.*, b.booking_ts::date AS booking_date "
            f"FROM src.{t} x JOIN src.bookings b USING (booking_id) WHERE {window}"
        )

    for table, sql in queries.items():
        df = add_audit_cols(read_sql(spark, sql), month).cache()
        rows = df.count()
        df.write.mode("overwrite").partitionBy("booking_date").parquet(lake_path("bronze", table))
        print(f"bronze.{table}: {rows} rows for {month}")
        df.unpersist()

    for table in DIM_TABLES:
        df = add_audit_cols(read_sql(spark, f"SELECT * FROM src.{table}"), month).cache()
        rows = df.count()
        df.write.mode("overwrite").partitionBy("_batch_month").parquet(lake_path("bronze", table))
        print(f"bronze.{table}: {rows} rows (snapshot)")
        df.unpersist()

    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--month", required=True, help="YYYY-MM, e.g. 2024-01")
    main(parser.parse_args().month)