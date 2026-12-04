"""Spark side: read prices.raw from Kafka and parse the JSON messages."""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from stream.config import Config

# Matches the producer's message: {coin, price_usd, event_ts, source}.
MESSAGE_SCHEMA = StructType(
    [
        StructField("coin", StringType()),
        StructField("price_usd", DoubleType()),
        StructField("event_ts", StringType()),
        StructField("source", StringType()),
    ]
)


def read_prices(spark: SparkSession, cfg: Config) -> DataFrame:
    """Streaming DataFrame of (coin, price_usd, ts). Malformed JSON gives nulls, dropped later."""
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.kafka_bootstrap_servers)
        .option("subscribe", cfg.kafka_topic)
        # Only used on the very first run; afterwards offsets come from the checkpoint.
        .option("startingOffsets", cfg.starting_offsets)
        # If Kafka retention deleted unread data, log a warning and continue instead of
        # crash-looping. With a 7-day retention this only happens after a week of downtime.
        .option("failOnDataLoss", "false")
        .load()
    )
    message = F.from_json(F.col("value").cast("string"), MESSAGE_SCHEMA).alias("m")
    return raw.select(message).select(
        F.col("m.coin").alias("coin"),
        F.col("m.price_usd").alias("price_usd"),
        F.to_timestamp(F.col("m.event_ts")).alias("ts"),
    )
