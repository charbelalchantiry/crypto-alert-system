"""Kafka: topic creation, producer setup and publishing with delivery reports."""

import json
import logging
import threading
from collections.abc import Callable

from confluent_kafka import KafkaError, KafkaException, Message, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from app.coingecko import PriceTick, backoff_delay
from app.config import Config
from app.dedup import LastPublishedTracker

log = logging.getLogger(__name__)

ADMIN_TIMEOUT_SECONDS = 10.0
FLUSH_TIMEOUT_SECONDS = 30.0

DeliveryCallback = Callable[[KafkaError | None, Message], None]


def _log_client_error(err: KafkaError) -> None:
    log.warning("Kafka client error: %s", err)


def _create_topic(admin: AdminClient, cfg: Config) -> None:
    existing = admin.list_topics(timeout=ADMIN_TIMEOUT_SECONDS).topics
    if cfg.kafka_topic in existing:
        log.info("Topic %s already exists", cfg.kafka_topic)
        return
    topic = NewTopic(
        cfg.kafka_topic,
        num_partitions=cfg.kafka_topic_partitions,
        replication_factor=cfg.kafka_topic_replication_factor,
    )
    future = admin.create_topics([topic], operation_timeout=ADMIN_TIMEOUT_SECONDS)[cfg.kafka_topic]
    try:
        future.result()
        log.info("Created topic %s (%d partitions)", cfg.kafka_topic, cfg.kafka_topic_partitions)
    except KafkaException as exc:
        if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise
        log.info("Topic %s already exists", cfg.kafka_topic)


def ensure_topic(cfg: Config, stop: threading.Event) -> bool:
    """Create the topic if missing, retrying until Kafka answers. False if stopped first."""
    admin = AdminClient(
        {"bootstrap.servers": cfg.kafka_bootstrap_servers, "error_cb": _log_client_error}
    )
    attempt = 0
    while not stop.is_set():
        try:
            _create_topic(admin, cfg)
            return True
        except KafkaException as exc:
            delay = backoff_delay(attempt)
            log.warning("Kafka not ready (%s), retrying in %.0fs", exc, delay)
            stop.wait(delay)
            attempt += 1
    return False


def build_producer(cfg: Config) -> Producer:
    return Producer(
        {
            "bootstrap.servers": cfg.kafka_bootstrap_servers,
            "client.id": "crypto-producer",
            "acks": "all",
            "enable.idempotence": True,
            "error_cb": _log_client_error,
        }
    )


def _delivery_callback(tick: PriceTick, tracker: LastPublishedTracker) -> DeliveryCallback:
    def on_delivery(err: KafkaError | None, msg: Message) -> None:
        if err is not None:
            log.error("Delivery failed for %s: %s", tick.coin, err)
            return
        tracker.mark_published(tick.coin, tick.last_updated_at)
        log.info(
            "Published %s %.6g @ %s to partition %d offset %d",
            tick.coin,
            tick.price_usd,
            tick.to_message()["event_ts"],
            msg.partition(),
            msg.offset(),
        )

    return on_delivery


def publish_ticks(
    producer: Producer, topic: str, ticks: list[PriceTick], tracker: LastPublishedTracker
) -> None:
    """Send one message per tick (key = coin symbol), then flush so delivery is known."""
    for tick in ticks:
        value = json.dumps(tick.to_message()).encode("utf-8")
        try:
            producer.produce(
                topic,
                key=tick.coin.encode("utf-8"),
                value=value,
                on_delivery=_delivery_callback(tick, tracker),
            )
        except BufferError:
            log.error("Producer queue full, %s will be retried next cycle", tick.coin)
        producer.poll(0)
    remaining = producer.flush(FLUSH_TIMEOUT_SECONDS)
    if remaining:
        log.warning("%d message(s) still undelivered after flush", remaining)
