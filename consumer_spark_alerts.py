import json
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, when, lit, current_timestamp, to_timestamp
)
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

KAFKA_BROKER = "localhost:9092"
TOPIC = "meteo-live"
THRESHOLDS_PATH = "config/thresholds.json"

# 1. Load provisional thresholds from config
with open(THRESHOLDS_PATH, "r", encoding="utf-8") as f:
    cfg = json.load(f)

default_tmax = cfg["default_tmax_p95"]
rain_1h_threshold = cfg["rain_1h_mm"]
station_thresholds = cfg["stations"]

# 2. Start Spark session with Kafka connector
spark = (
    SparkSession.builder
    .appName("ClimatStreamingAlerts")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
    )
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# 3. Schema matching producer_open_meteo.py output
weather_schema = StructType([
    StructField("station_id", StringType(), True),
    StructField("horodatage", StringType(), True),
    StructField("temperature_c", DoubleType(), True),
    StructField("precipitation_mm", DoubleType(), True),
    StructField("vent_ms", DoubleType(), True),
    StructField("source", StringType(), True),
])

# 4. Read stream from Kafka
raw_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BROKER)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "latest")
    .load()
)

parsed_df = (
    raw_df
    .selectExpr("CAST(value AS STRING) AS json_str")
    .select(from_json(col("json_str"), weather_schema).alias("data"))
    .select("data.*")
    .withColumn("horodatage", to_timestamp(col("horodatage")))
)

# 5. Attach per-station heatwave threshold (tmax_p95)
tmax_expr = lit(default_tmax)
for st_id, thr in station_thresholds.items():
    tmax_expr = when(col("station_id") == st_id, lit(thr)).otherwise(tmax_expr)

with_thr_df = parsed_df.withColumn("tmax_seuil", tmax_expr)

# 6. Detect Canicule (pre-alert) and Fortes pluies alerts
canicule_alerts = (
    with_thr_df
    .filter(col("temperature_c") > col("tmax_seuil"))
    .select(
        col("station_id"),
        col("horodatage"),
        lit("CANICULE").alias("type_alerte"),
        lit("PRE_ALERTE").alias("niveau"),
        col("temperature_c").alias("valeur"),
        col("tmax_seuil").alias("seuil"),
    )
)

pluie_alerts = (
    with_thr_df
    .filter(col("precipitation_mm") >= lit(rain_1h_threshold))
    .select(
        col("station_id"),
        col("horodatage"),
        lit("FORTES_PLUIES").alias("type_alerte"),
        lit("ALERTE").alias("niveau"),
        col("precipitation_mm").alias("valeur"),
        lit(rain_1h_threshold).alias("seuil"),
    )
)

alerts_df = canicule_alerts.unionByName(pluie_alerts)

# 7. Output alerts to console (later: write to Hive/Parquet/Streamlit)
query = (
    alerts_df.writeStream
    .outputMode("append")
    .format("console")
    .option("truncate", "false")
    .start()
)

query.awaitTermination()