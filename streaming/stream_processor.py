from pyspark.sql import SparkSession
from pyspark.sql.types import *
from pyspark.sql.functions import *
import redis
import json

spark = SparkSession.builder \
    .appName("EnergyStreaming") \
    .master("local[2]") \
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"
    ) \
    .config("spark.driver.host", "127.0.0.1") \
    .config("spark.driver.bindAddress", "127.0.0.1") \
    .config("spark.local.dir", "C:/tmp/spark") \
    .config("spark.sql.warehouse.dir", "C:/tmp/hive") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")


redis_client = redis.Redis(
    host="localhost",
    port=6379,
    decode_responses=True
)

# Define schema
schema = StructType([
    StructField("datetime", StringType(), True),
    StructField("Global_active_power", DoubleType(), True),
    StructField("Global_reactive_power", DoubleType(), True),
    StructField("Voltage", DoubleType(), True),
    StructField("Global_intensity", DoubleType(), True),
    StructField("Sub_metering_1", DoubleType(), True),
    StructField("Sub_metering_2", DoubleType(), True),
    StructField("Sub_metering_3", DoubleType(), True),
])

# Read Kafka stream
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "energy-stream") \
    .option("startingOffsets", "latest") \
    .load()

# Convert Kafka binary to string
json_df = df.selectExpr("CAST(value AS STRING) as json_string")

# Parse JSON
parsed_df = json_df.select(
    from_json(col("json_string"), schema).alias("data")
)

final_df = parsed_df.select("data.*")
# Flatten columns
analytics_df = final_df.withColumn(
    "power_status",
    when(col("Global_active_power") < 2, "LOW")
    .when(col("Global_active_power") < 4, "MEDIUM")
    .otherwise("HIGH")
)

analytics_df = analytics_df.withColumn(
    "event_time",
    to_timestamp(col("datetime"), "yyyy-MM-dd HH:mm:ss")
)

watermarked_df = analytics_df.withWatermark(
    "event_time",
    "30 minutes"
)

windowed_df = watermarked_df.groupBy(
    window(col("event_time"), "10 seconds"),
    col("power_status")
).agg(
    avg("Global_active_power").alias("avg_power"),
    max("Voltage").alias("max_voltage"),
    avg("Global_intensity").alias("avg_intensity"),
    count("*").alias("record_count")
)

def write_to_redis(batch_df, batch_id):

    rows = batch_df.collect()

    for row in rows:

        key = f"{row['power_status']}"

        value = {
            "window_start": str(row["window"]["start"]),
            "window_end": str(row["window"]["end"]),
            "avg_power": row["avg_power"],
            "max_voltage": row["max_voltage"],
            "avg_intensity": row["avg_intensity"]
        }

        redis_client.set(key, json.dumps(value))

    print(f"Batch {batch_id} written to Redis")

# Show structured stream
query = windowed_df.writeStream \
    .outputMode("complete") \
    .foreachBatch(write_to_redis) \
    .start()

query.awaitTermination()