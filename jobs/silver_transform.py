import argparse

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

MAX_VTAT_MIN = 60
MIN_FARE_PER_KM = 2.0
MAX_FARE_PER_KM = 200.0 


def latest_per_booking(df: DataFrame) -> DataFrame:
    w = Window.partitionBy("booking_id").orderBy(F.col("_ingested_at").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def strip_quotes(col_name: str):
    return F.trim(F.regexp_replace(F.col(col_name), '"', ""))


def build_silver(bookings, cancellations, ride_details, payments, locations) -> DataFrame:
    b = latest_per_booking(bookings).select(
        "booking_id",
        strip_quotes("booking_code").alias("booking_code"),
        strip_quotes("customer_id").alias("customer_id"),
        "booking_ts",
        F.trim("booking_status").alias("booking_status"),
        F.trim("vehicle_type").alias("vehicle_type"),
        "pickup_location_id",
        "drop_location_id",
        F.col("avg_vtat").cast("double").alias("avg_vtat_min"),
        F.col("avg_ctat").cast("double").alias("avg_ctat_min"),
    )
    c = latest_per_booking(cancellations).select(
        "booking_id", "cancelled_by", F.trim("reason").alias("cancellation_reason"))
    r = latest_per_booking(ride_details).select(
        "booking_id",
        F.col("ride_distance_km").cast("double").alias("ride_distance_km"),
        F.col("driver_rating").cast("double").alias("driver_rating"),
        F.col("customer_rating").cast("double").alias("customer_rating"),
    )
    p = latest_per_booking(payments).select(
        "booking_id",
        F.col("booking_value").cast("double").alias("booking_value"),
        F.trim("payment_method").alias("payment_method"),
    )
    pick = locations.select(F.col("location_id").alias("pickup_location_id"),
                            F.trim("location_name").alias("pickup_location"))
    drop = locations.select(F.col("location_id").alias("drop_location_id"),
                            F.trim("location_name").alias("drop_location"))

    df = (b.join(c, "booking_id", "left")
           .join(r, "booking_id", "left")
           .join(p, "booking_id", "left")
           .join(F.broadcast(pick), "pickup_location_id", "left")
           .join(F.broadcast(drop), "drop_location_id", "left"))

    status = F.col("booking_status")
    df = (df
        .withColumn("booking_date", F.to_date("booking_ts"))
        .withColumn("booking_hour", F.hour("booking_ts"))
        .withColumn("day_of_week", F.date_format("booking_ts", "E"))
        .withColumn("is_weekend", F.dayofweek("booking_ts").isin(1, 7))
        .withColumn("outcome",
            F.when(status == "Completed", "Completed")
             .when(status == "Cancelled by Customer", "Customer Cancelled")
             .when(status == "Cancelled by Driver", "Driver Cancelled")
             .when(status == "Incomplete", "Incomplete")
             .when(status == "No Driver Found", "No Driver Found")
             .otherwise("Unknown"))
        .withColumn("is_completed", status == "Completed")
        .withColumn("fare_per_km",
            F.when(F.col("ride_distance_km") > 0,
                   F.round(F.col("booking_value") / F.col("ride_distance_km"), 2))))

    completed = F.col("is_completed")
    df = (df
        .withColumn("flag_bad_distance", completed & (F.coalesce(F.col("ride_distance_km"), F.lit(0)) <= 0))
        .withColumn("flag_bad_value", completed & (F.coalesce(F.col("booking_value"), F.lit(0)) <= 0))
        .withColumn("flag_fare_per_km_outlier",
            F.coalesce((F.col("fare_per_km") < MIN_FARE_PER_KM) | (F.col("fare_per_km") > MAX_FARE_PER_KM),
                       F.lit(False)))
        .withColumn("flag_bad_rating",
            F.coalesce(~F.col("driver_rating").between(1, 5) | ~F.col("customer_rating").between(1, 5),
                       F.lit(False)))
        .withColumn("flag_slow_pickup", F.coalesce(F.col("avg_vtat_min") > MAX_VTAT_MIN, F.lit(False))))
    flags = [c for c in df.columns if c.startswith("flag_")]
    df = df.withColumn("is_anomaly", F.greatest(*[F.col(f) for f in flags]))

    return df.withColumn("_silver_updated_at", F.current_timestamp())


def main(month: str) -> None:
    from delta.tables import DeltaTable

    from jobs.common.spark_session import get_spark, lake_path

    spark = get_spark(f"silver_{month}")
    start, end = f"{month}-01", F.add_months(F.lit(f"{month}-01").cast("date"), 1)

    def bronze(table: str) -> DataFrame:
        df = spark.read.parquet(lake_path("bronze", table))
        return df.filter((F.col("booking_date") >= F.lit(start).cast("date")) & (F.col("booking_date") < end))

    def bronze_dim(table: str) -> DataFrame:
        df = spark.read.parquet(lake_path("bronze", table))
        latest = df.agg(F.max("_batch_month")).first()[0]
        return df.filter(F.col("_batch_month") == latest)

    silver = build_silver(bronze("bookings"), bronze("cancellations"), bronze("ride_details"),
                          bronze("payments"), bronze_dim("locations")).cache()
    rows = silver.count()

    target = lake_path("silver", "rides")
    if DeltaTable.isDeltaTable(spark, target):
        (DeltaTable.forPath(spark, target).alias("t")
            .merge(silver.alias("s"), "t.booking_id = s.booking_id")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute())
    else:
        silver.write.format("delta").partitionBy("booking_date").save(target)

    anomalies = silver.filter("is_anomaly").count()
    print(f"silver.rides: {rows} rows merged for {month} ({anomalies} flagged as anomalies)")
    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--month", required=True, help="YYYY-MM, e.g. 2024-01")
    main(parser.parse_args().month)