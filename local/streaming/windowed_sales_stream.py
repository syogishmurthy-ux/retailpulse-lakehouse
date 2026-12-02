"""
Local Spark Structured Streaming job reading Kafka directly.

    pip install pyspark==4.0.1
    python local/streaming/windowed_sales_stream.py

Prints revenue per store per 5-minute window to the console as windows update.
"""

import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "src"))
from retailpulse.transforms import windowed_store_sales  # noqa: E402

SALE_EVENT_SCHEMA = StructType([
    StructField("sale_event_id", StringType()),
    StructField("store_id", StringType()),
    StructField("product_id", StringType()),
    StructField("quantity", IntegerType()),
    StructField("unit_price", DoubleType()),
    StructField("event_time", StringType()),
    StructField("payment_type", StringType()),
])

spark = (
    SparkSession.builder.master("local[2]")
    .appName("retailpulse-windowed-sales")
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

# Read raw bytes from Kafka and parse the JSON value into columns
sales_stream = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "pos.sales")
    .option("startingOffsets", "latest")
    .load()
    .select(F.from_json(F.col("value").cast("string"), SALE_EVENT_SCHEMA).alias("sale"))
    .select("sale.*")
    .withColumn("event_time", F.to_timestamp("event_time"))
    .withColumn("sales_amount", F.col("quantity") * F.col("unit_price"))
    .filter("quantity > 0 AND store_id IS NOT NULL")
)

# 5-minute tumbling windows, accept events up to 10 minutes late
store_windows = windowed_store_sales(sales_stream, "5 minutes", "10 minutes")

# "update" mode prints a window every time its numbers change; "append" would wait until the watermark closes it
query = (
    store_windows.writeStream
    .outputMode("update")
    .format("console")
    .option("truncate", "false")
    .option("checkpointLocation", "/tmp/retailpulse_checkpoints/windowed_sales")
    .trigger(processingTime="10 seconds")
    .start()
)
query.awaitTermination()
