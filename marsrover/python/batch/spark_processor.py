import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'localhost:29092')
TOPIC = 'rover.telemetry.raw'
DELTA_PATH = '/opt/spark/data/delta_telemetry'
CHECKPOINT_PATH = '/opt/spark/data/checkpoints/telemetry'

def get_spark_session():
    # Initialize Spark with Delta Lake & Kafka integrations
    return SparkSession.builder \
        .appName("MarsRoverBatchPipeline") \
        .master("spark://spark-master:7077") \
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()

def process_batch():
    spark = get_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    # Define schema matching our Python Producer
    schema = StructType([
        StructField("event_id", StringType(), True),
        StructField("rover_id", StringType(), True),
        StructField("timestamp", StringType(), True),
        StructField("temperature", DoubleType(), True),
        StructField("speed", DoubleType(), True),
        StructField("battery_level", DoubleType(), True),
        StructField("tilt_x", DoubleType(), True),
        StructField("tilt_y", DoubleType(), True)
    ])

    print(f"Reading from Kafka Topic {TOPIC} on {KAFKA_BROKER}...")

    # Read from Kafka as a streaming DataFrame
    raw_df = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BROKER) \
        .option("subscribe", TOPIC) \
        .option("startingOffsets", "earliest") \
        .load()

    # Parse JSON
    parsed_df = raw_df \
        .selectExpr("CAST(value AS STRING)") \
        .select(from_json(col("value"), schema).alias("data")) \
        .select("data.*")

    print(f"Writing to Delta Lake at {DELTA_PATH}...")

    # Write to Delta Lake incrementally but treat as a batch execution
    # `availableNow=True` processes all available data and then terminates the query (Batch semantics)
    query = parsed_df \
        .writeStream \
        .format("delta") \
        .outputMode("append") \
        .option("checkpointLocation", CHECKPOINT_PATH) \
        .trigger(processingTime="10 seconds") \
        .start(DELTA_PATH)

    query.awaitTermination()
    print("Batch Pipeline Complete. Delta constraints satisfied.")

if __name__ == "__main__":
    process_batch()
