from __future__ import annotations

import logging
import socket
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession
    from pyspark.sql.types import StructType

LOGGER = logging.getLogger(__name__)


def kafka_package_coordinate(spark_version: str) -> str:
    """Return the Maven coordinate for Spark's Kafka SQL connector matching the Spark major version."""
    major = int(spark_version.split(".", 1)[0])
    scala_binary = "2.13" if major >= 4 else "2.12"
    return f"org.apache.spark:spark-sql-kafka-0-10_{scala_binary}:{spark_version}"


def is_kafka_reachable(bootstrap_servers: str, timeout_sec: float = 1.0) -> bool:
    """Best-effort TCP check against the first configured Kafka bootstrap host:port."""
    first = bootstrap_servers.split(",", 1)[0].strip()
    if not first or ":" not in first:
        return False
    host, port_str = first.rsplit(":", 1)
    try:
        port = int(port_str)
    except ValueError:
        return False
    try:
        with socket.create_connection((host, port), timeout=timeout_sec):
            return True
    except OSError:
        return False


def transaction_event_spark_schema() -> StructType:
    """Spark StructType matching hm_pipeline.schemas.transaction.TransactionEvent JSON payloads."""
    from pyspark.sql.types import (
        IntegerType,
        LongType,
        StringType,
        StructField,
        StructType,
    )

    return StructType(
        [
            StructField("event_id", StringType(), True),
            StructField("schema_version", IntegerType(), True),
            StructField("source_dataset", StringType(), True),
            StructField("source_file", StringType(), True),
            StructField("source_row_number", LongType(), True),
            StructField("event_date", StringType(), True),
            StructField("ingested_at", StringType(), True),
            StructField("customer_id", StringType(), True),
            StructField("article_id", StringType(), True),
            StructField("price", StringType(), True),
            StructField("sales_channel_id", IntegerType(), True),
        ]
    )


def parse_kafka_transactions(raw_kafka_df: DataFrame) -> DataFrame:
    """Decode Kafka JSON payloads into typed Zone-1 transaction rows, filtering malformed records."""
    from pyspark.sql import functions as F

    schema = transaction_event_spark_schema()
    parsed = raw_kafka_df.select(
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.from_json(F.col("value").cast("string"), schema).alias("evt"),
    )
    return (
        parsed.select(
            "kafka_topic",
            "kafka_partition",
            "kafka_offset",
            "kafka_timestamp",
            F.col("evt.event_id").alias("event_id"),
            F.col("evt.schema_version").alias("schema_version"),
            F.col("evt.source_dataset").alias("source_dataset"),
            F.col("evt.source_file").alias("source_file"),
            F.col("evt.source_row_number").alias("source_row_number"),
            F.col("evt.event_date").alias("event_date"),
            F.to_date(F.col("evt.event_date"), "yyyy-MM-dd").alias("t_dat"),
            F.col("evt.ingested_at").alias("ingested_at"),
            F.trim(F.col("evt.customer_id")).alias("customer_id"),
            F.trim(F.col("evt.article_id")).alias("article_id"),
            F.col("evt.price").cast("decimal(12, 6)").alias("price"),
            F.col("evt.sales_channel_id").cast("int").alias("sales_channel_id"),
        )
        .where(
            F.col("event_id").isNotNull()
            & F.col("t_dat").isNotNull()
            & F.col("customer_id").isNotNull()
            & F.col("article_id").isNotNull()
            & F.col("price").isNotNull()
            & (F.col("price") >= 0)
            & F.col("sales_channel_id").isin(1, 2)
        )
    )


def consume_kafka_to_raw(
    spark: SparkSession,
    bootstrap_servers: str,
    topic: str,
    output_dir: Path,
    checkpoint_dir: Path,
    starting_offsets: str = "earliest",
) -> dict[str, Any]:
    """Drain available Kafka transaction events into Zone-1 Raw Parquet via Structured Streaming."""
    output_dir.mkdir(parents=True, exist_ok=True)
    checkpoint_dir.mkdir(parents=True, exist_ok=True)

    stream_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )
    decoded_df = parse_kafka_transactions(stream_df)

    query = (
        decoded_df.writeStream.format("parquet")
        .outputMode("append")
        .partitionBy("event_date")
        .option("checkpointLocation", str(checkpoint_dir))
        .trigger(availableNow=True)
        .start(str(output_dir))
    )
    query.awaitTermination()
    progress = query.recentProgress
    rows_written = sum(int(item.get("numInputRows", 0)) for item in progress)
    LOGGER.info(
        "Consumed %d Kafka events from %s into %s",
        rows_written,
        topic,
        output_dir,
    )
    return {
        "topic": topic,
        "bootstrap_servers": bootstrap_servers,
        "output_dir": str(output_dir),
        "checkpoint_dir": str(checkpoint_dir),
        "rows_written": rows_written,
        "batches": len(progress),
    }
