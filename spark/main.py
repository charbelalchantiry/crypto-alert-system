"""Spark Structured Streaming job: Kafka prices.raw -> TimescaleDB prices."""

import logging
import sys
import time
from pathlib import Path

from pyspark.sql import SparkSession

from stream.alerts import AlertRule
from stream.config import Config, ConfigError, load_config, setup_logging
from stream.job import read_prices
from stream.sink import PriceSink, open_pool

log = logging.getLogger("stream.main")

HEARTBEAT_EVERY_SECONDS = 30


def write_heartbeat(path: str) -> None:
    Path(path).write_text(str(time.time()), encoding="utf-8")


def alert_rule(cfg: Config) -> AlertRule:
    return AlertRule(
        window_minutes=cfg.alert_window_minutes,
        threshold_pct=cfg.alert_threshold_pct,
        max_gap_seconds=cfg.alert_max_gap_seconds,
    )


def main() -> int:
    try:
        cfg = load_config()
    except ConfigError as exc:
        setup_logging("ERROR")
        log.error("%s", exc)
        return 1
    setup_logging(cfg.log_level)

    pool = open_pool(cfg)
    spark = SparkSession.builder.appName("crypto-prices-stream").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    query = (
        read_prices(spark, cfg)
        .writeStream.queryName("prices_to_timescaledb")
        .foreachBatch(PriceSink(pool, alert_rule(cfg)).write_batch)
        .option("checkpointLocation", cfg.checkpoint_dir)
        .trigger(processingTime=f"{cfg.trigger_seconds} seconds")
        .start()
    )
    log.info(
        "Streaming %s -> prices every %ds (checkpoint %s); alerts at +/-%s%% over %d min",
        cfg.kafka_topic,
        cfg.trigger_seconds,
        cfg.checkpoint_dir,
        cfg.alert_threshold_pct,
        cfg.alert_window_minutes,
    )

    try:
        while query.isActive:
            write_heartbeat(cfg.heartbeat_file)
            query.awaitTermination(HEARTBEAT_EVERY_SECONDS)
    except Exception:
        # The container restarts and resumes from the last committed batch.
        log.exception("Streaming query failed")
        return 1
    finally:
        pool.close()
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
