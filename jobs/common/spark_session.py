import glob
import os

from pyspark.sql import SparkSession


def get_spark(app_name: str) -> SparkSession:
    jars = ",".join(glob.glob(os.path.join(os.environ.get("SPARK_JARS_DIR", "/opt/spark-jars"), "*.jar")))
    return (
        SparkSession.builder.appName(app_name)
        .master("local[2]")
        .config("spark.jars", jars)
        .config("spark.driver.memory", "1500m")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.hadoop.fs.s3a.endpoint", os.environ["S3_ENDPOINT"])
        .config("spark.hadoop.fs.s3a.access.key", os.environ["S3_ACCESS_KEY"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["S3_SECRET_KEY"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )


def lake_path(layer: str, table: str) -> str:
    return f"s3a://{os.environ.get('LAKE_BUCKET', 'lake')}/{layer}/{table}"