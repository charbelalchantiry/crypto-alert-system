"""Producer entry point: poll CoinGecko, publish new prices to Kafka, stop cleanly on SIGTERM."""

import logging
import signal
import sys
import threading
import time
from pathlib import Path
from types import FrameType

import requests
from confluent_kafka import Producer

from app.coingecko import fetch_prices, parse_prices
from app.config import Config, ConfigError, load_config, setup_logging
from app.dedup import LastPublishedTracker
from app.kafka_io import FLUSH_TIMEOUT_SECONDS, build_producer, ensure_topic, publish_ticks

log = logging.getLogger("app.main")


def install_signal_handlers(stop: threading.Event) -> None:
    def handle(signum: int, _frame: FrameType | None) -> None:
        log.info("Received %s, shutting down", signal.Signals(signum).name)
        stop.set()

    signal.signal(signal.SIGTERM, handle)
    signal.signal(signal.SIGINT, handle)


def write_heartbeat(path: str) -> None:
    Path(path).write_text(str(time.time()), encoding="utf-8")


def run_cycle(
    cfg: Config,
    session: requests.Session,
    producer: Producer,
    tracker: LastPublishedTracker,
    stop: threading.Event,
) -> None:
    payload = fetch_prices(session, cfg, stop)
    if payload is None:
        return
    ticks = parse_prices(payload, cfg.coins)
    new_ticks = [t for t in ticks if tracker.is_new(t.coin, t.last_updated_at)]
    for tick in ticks:
        if tick not in new_ticks:
            log.info("%s unchanged since last publish, skipping", tick.coin)
    if new_ticks:
        publish_ticks(producer, cfg.kafka_topic, new_ticks, tracker)


def poll_loop(cfg: Config, producer: Producer, stop: threading.Event) -> None:
    tracker = LastPublishedTracker()
    with requests.Session() as session:
        while not stop.is_set():
            try:
                run_cycle(cfg, session, producer, tracker, stop)
            except Exception:
                log.exception("Unexpected error in poll cycle, continuing")
            write_heartbeat(cfg.heartbeat_file)
            stop.wait(cfg.fetch_interval)


def main() -> int:
    try:
        cfg = load_config()
    except ConfigError as exc:
        setup_logging("ERROR")
        log.error("%s", exc)
        return 1
    setup_logging(cfg.log_level)

    stop = threading.Event()
    install_signal_handlers(stop)

    if not ensure_topic(cfg, stop):
        return 0
    producer = build_producer(cfg)
    log.info(
        "Polling %s every %ds -> topic %s",
        ", ".join(cfg.coins.values()),
        cfg.fetch_interval,
        cfg.kafka_topic,
    )
    poll_loop(cfg, producer, stop)

    remaining = producer.flush(FLUSH_TIMEOUT_SECONDS)
    if remaining:
        log.warning("%d message(s) undelivered at shutdown", remaining)
    log.info("Producer stopped")
    return 0


if __name__ == "__main__":
    sys.exit(main())
