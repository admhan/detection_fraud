"""
Spark Structured Streaming — Real-Time Fraud Detection Pipeline

Fraud rules:
  1. HIGH_AMOUNT        — amount > 1000
  2. HIGH_FREQUENCY     — > 3 transactions from same user in a 1-minute window
  3. MULTIPLE_LOCATIONS — > 2 distinct locations from same user in a 5-minute window

Sinks per rule:
  console  : Rule 1 (append) | Rules 2-3 (update)
  parquet  : Rule 1 (append) | Rules 2-3 (foreachBatch → append micro-batches)
  kafka    : all rules → topic 'fraud-alerts'

Usage:
  spark-submit \\
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \\
    streaming_job.py [duration_seconds]
"""

import os
import sys
import time

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, from_json, lit, to_json, struct,
    current_timestamp, window, approx_count_distinct,
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, TimestampType,
)

# ── Paths ──────────────────────────────────────────────────────────────────────
_HERE       = os.path.dirname(os.path.abspath(__file__))
OUTPUT_DIR  = os.path.join(_HERE, "..", "output", "fraud_alerts")
CKPT_DIR    = os.path.join(_HERE, "..", "output", "checkpoints")

os.makedirs(OUTPUT_DIR, exist_ok=True)
os.makedirs(CKPT_DIR, exist_ok=True)

# ── Kafka config ───────────────────────────────────────────────────────────────
KAFKA_BROKER  = os.environ.get("KAFKA_BROKER", "localhost:9092")
INPUT_TOPIC   = "transactions"
OUTPUT_TOPIC  = "fraud-alerts"

# ── Transaction schema ─────────────────────────────────────────────────────────
TX_SCHEMA = StructType([
    StructField("user_id",        StringType(),   nullable=True),
    StructField("transaction_id", StringType(),   nullable=True),
    StructField("amount",         DoubleType(),   nullable=True),
    StructField("currency",       StringType(),   nullable=True),
    StructField("timestamp",      TimestampType(), nullable=True),
    StructField("location",       StringType(),   nullable=True),
    StructField("method",         StringType(),   nullable=True),
])


# ── Session ────────────────────────────────────────────────────────────────────

def build_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("FraudDetectionPipeline")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
        .getOrCreate()
    )


# ── Ingest ─────────────────────────────────────────────────────────────────────

def read_kafka_stream(spark: SparkSession) -> DataFrame:
    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", INPUT_TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )
    return (
        raw
        .selectExpr("CAST(value AS STRING) AS json_str")
        .select(from_json(col("json_str"), TX_SCHEMA).alias("d"))
        .select("d.*")
        .filter(col("user_id").isNotNull())   # discard parse failures
    )


# ── Fraud rules ────────────────────────────────────────────────────────────────

def rule_high_value(df: DataFrame) -> DataFrame:
    """Rule 1 — Flag any transaction where amount > 1000."""
    return (
        df.filter(col("amount") > 1000)
        .withColumn("fraud_type", lit("HIGH_AMOUNT"))
        .withColumn("detected_at", current_timestamp())
    )


def rule_high_frequency(df: DataFrame) -> DataFrame:
    """Rule 2 — > 3 transactions from same user within a 1-minute window."""
    return (
        df
        .withWatermark("timestamp", "30 seconds")
        .groupBy(window(col("timestamp"), "1 minute"), col("user_id"))
        .count()
        .filter(col("count") > 3)
        .withColumn("fraud_type",   lit("HIGH_FREQUENCY"))
        .withColumn("window_start", col("window.start").cast(StringType()))
        .withColumn("window_end",   col("window.end").cast(StringType()))
        .drop("window")
        .withColumn("detected_at", current_timestamp())
    )


def rule_multi_location(df: DataFrame) -> DataFrame:
    """Rule 3 — > 2 distinct locations for same user in a 5-minute window (approx HLL count)."""
    return (
        df
        .withWatermark("timestamp", "1 minute")
        .groupBy(window(col("timestamp"), "5 minutes"), col("user_id"))
        .agg(approx_count_distinct("location").alias("location_count"))
        .filter(col("location_count") > 2)
        .withColumn("fraud_type",   lit("MULTIPLE_LOCATIONS"))
        .withColumn("window_start", col("window.start").cast(StringType()))
        .withColumn("window_end",   col("window.end").cast(StringType()))
        .drop("window")
        .withColumn("detected_at", current_timestamp())
    )


# ── Sink helpers ───────────────────────────────────────────────────────────────

def _kafka_df(df: DataFrame) -> DataFrame:
    """Convert any fraud DataFrame to Kafka key/value format."""
    return df.select(
        col("user_id").cast("string").alias("key"),
        to_json(struct([col(c) for c in df.columns])).alias("value"),
    )


def sink_console(df: DataFrame, name: str, mode: str):
    return (
        df.writeStream
        .queryName(f"{name}_console")
        .format("console")
        .outputMode(mode)
        .option("truncate", "false")
        .option("numRows", 20)
        .option("checkpointLocation", f"{CKPT_DIR}/{name}_console")
        .start()
    )


def sink_parquet_append(df: DataFrame, name: str):
    """For non-aggregated streams — plain append to Parquet."""
    return (
        df.writeStream
        .queryName(f"{name}_parquet")
        .format("parquet")
        .outputMode("append")
        .option("path", f"{OUTPUT_DIR}/{name}")
        .option("checkpointLocation", f"{CKPT_DIR}/{name}_parquet")
        .start()
    )


def sink_parquet_foreach(df: DataFrame, name: str, mode: str):
    """For aggregated streams — write each micro-batch to Parquet."""
    path = f"{OUTPUT_DIR}/{name}"

    def _write_batch(batch_df: DataFrame, epoch_id: int):
        if not batch_df.isEmpty():
            batch_df.write.mode("append").parquet(path)

    return (
        df.writeStream
        .queryName(f"{name}_parquet")
        .foreachBatch(_write_batch)
        .outputMode(mode)
        .option("checkpointLocation", f"{CKPT_DIR}/{name}_parquet")
        .start()
    )


def sink_kafka(df: DataFrame, name: str, mode: str):
    return (
        _kafka_df(df).writeStream
        .queryName(f"{name}_kafka")
        .format("kafka")
        .outputMode(mode)
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("topic", OUTPUT_TOPIC)
        .option("checkpointLocation", f"{CKPT_DIR}/{name}_kafka")
        .start()
    )


# ── Main ───────────────────────────────────────────────────────────────────────

def main():
    duration = int(sys.argv[1]) if len(sys.argv) > 1 else None

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    print(f"[fraud-detection] Connecting to Kafka at {KAFKA_BROKER}")
    parsed = read_kafka_stream(spark)

    # ── Rule 1: High-value ────────────────────────────────────────────────────
    r1 = rule_high_value(parsed)
    sink_console(r1, "r1_high_value", mode="append")
    sink_parquet_append(r1, "r1_high_value")
    sink_kafka(r1, "r1_high_value", mode="append")

    # ── Rule 2: High-frequency ────────────────────────────────────────────────
    r2 = rule_high_frequency(parsed)
    sink_console(r2, "r2_high_frequency", mode="update")
    sink_parquet_foreach(r2, "r2_high_frequency", mode="update")
    sink_kafka(r2, "r2_high_frequency", mode="update")

    # ── Rule 3: Multiple locations ────────────────────────────────────────────
    r3 = rule_multi_location(parsed)
    sink_console(r3, "r3_multi_location", mode="update")
    sink_parquet_foreach(r3, "r3_multi_location", mode="update")
    sink_kafka(r3, "r3_multi_location", mode="update")

    active = len(spark.streams.active)
    print(f"[fraud-detection] {active} streaming queries active. Listening for fraud...")

    if duration:
        print(f"[fraud-detection] Running for {duration}s then stopping.")
        time.sleep(duration)
        for q in spark.streams.active:
            q.stop()
    else:
        spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
