from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_gold(silver: DataFrame) -> dict[str, DataFrame]:
    s = silver

    dim_date = (s.select("booking_date").distinct()
        .select(
            F.date_format("booking_date", "yyyyMMdd").cast("int").alias("date_key"),
            F.col("booking_date").alias("date"),
            F.year("booking_date").alias("year"),
            F.quarter("booking_date").alias("quarter"),
            F.month("booking_date").alias("month"),
            F.date_format("booking_date", "MMM").alias("month_name"),
            F.dayofmonth("booking_date").alias("day"),
            F.date_format("booking_date", "E").alias("day_of_week"),
            F.dayofweek("booking_date").isin(1, 7).alias("is_weekend")))

    dim_location = (s.select(F.col("pickup_location_id").alias("location_key"),
                             F.col("pickup_location").alias("location_name"))
        .union(s.select(F.col("drop_location_id"), F.col("drop_location")))
        .distinct())

    fact_bookings = s.select(
        "booking_id", "booking_code", "customer_id",
        F.date_format("booking_date", "yyyyMMdd").cast("int").alias("date_key"),
        "booking_ts", "booking_hour",
        F.col("pickup_location_id").alias("pickup_location_key"),
        F.col("drop_location_id").alias("drop_location_key"),
        "vehicle_type", "payment_method", "outcome", "is_completed",
        "cancelled_by", "cancellation_reason",
        "booking_value", "ride_distance_km", "fare_per_km",
        "avg_vtat_min", "avg_ctat_min", "driver_rating", "customer_rating",
        *[c for c in s.columns if c.startswith("flag_")], "is_anomaly")

    def kpis(df: DataFrame) -> DataFrame:
        return df.agg(
            F.count("*").alias("total_bookings"),
            F.sum(F.col("is_completed").cast("int")).alias("completed_rides"),
            F.sum((F.col("outcome") == "Customer Cancelled").cast("int")).alias("customer_cancellations"),
            F.sum((F.col("outcome") == "Driver Cancelled").cast("int")).alias("driver_cancellations"),
            F.sum((F.col("outcome") == "No Driver Found").cast("int")).alias("no_driver_found"),
            F.sum((F.col("outcome") == "Incomplete").cast("int")).alias("incomplete_rides"),
            F.round(F.sum(F.when(F.col("is_completed"), F.col("booking_value"))), 2).alias("revenue"),
            F.round(F.avg(F.when(F.col("is_completed"), F.col("booking_value"))), 2).alias("avg_fare"),
            F.round(F.avg(F.when(F.col("is_completed"), F.col("fare_per_km"))), 2).alias("avg_fare_per_km"),
            F.round(F.avg("avg_vtat_min"), 2).alias("avg_pickup_wait_min"),
            F.round(F.avg("driver_rating"), 2).alias("avg_driver_rating"),
            F.sum(F.col("is_anomaly").cast("int")).alias("anomalies"))

    def with_rates(df: DataFrame) -> DataFrame:
        return (df
            .withColumn("completion_rate", F.round(F.col("completed_rides") / F.col("total_bookings"), 4))
            .withColumn("cancellation_rate", F.round(
                (F.col("customer_cancellations") + F.col("driver_cancellations")) / F.col("total_bookings"), 4))
            .withColumn("no_driver_rate", F.round(F.col("no_driver_found") / F.col("total_bookings"), 4)))

    agg_daily = with_rates(kpis(s.groupBy(
        F.date_format("booking_date", "yyyyMMdd").cast("int").alias("date_key"))))

    agg_location_hour = with_rates(kpis(s.groupBy(
        F.col("pickup_location_id").alias("pickup_location_key"),
        F.col("pickup_location").alias("pickup_location"),
        "booking_hour")))

    agg_cancellation_reasons = (s.filter(F.col("cancelled_by").isNotNull())
        .groupBy("cancelled_by", "cancellation_reason", "vehicle_type")
        .agg(F.count("*").alias("bookings")))

    return {
        "dim_date": dim_date,
        "dim_location": dim_location,
        "fact_bookings": fact_bookings,
        "agg_daily_kpis": agg_daily,
        "agg_location_hour": agg_location_hour,
        "agg_cancellation_reasons": agg_cancellation_reasons,
    }


def main() -> None:
    from jobs.common.spark_session import get_spark, lake_path

    spark = get_spark("gold_build")
    silver = spark.read.format("delta").load(lake_path("silver", "rides")).cache()

    for name, df in build_gold(silver).items():
        df = df.cache()
        rows = df.count()
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(lake_path("gold", name))
        print(f"gold.{name}: {rows} rows")
        df.unpersist()

    spark.stop()


if __name__ == "__main__":
    main()