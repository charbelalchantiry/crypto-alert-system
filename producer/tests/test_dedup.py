import threading
from typing import Any

import pytest

from app import main
from app.coingecko import PriceTick
from app.config import Config
from app.dedup import LastPublishedTracker

CFG = Config(
    kafka_bootstrap_servers="unused:9092",
    kafka_topic="prices.raw",
    kafka_topic_partitions=3,
    kafka_topic_replication_factor=1,
    coingecko_base_url="http://unused",
    coins={"bitcoin": "BTC", "ethereum": "ETH"},
    fetch_interval=60,
    http_timeout=10.0,
    http_max_retries=0,
    heartbeat_file="unused",
    log_level="INFO",
)


def test_first_sighting_is_new() -> None:
    assert LastPublishedTracker().is_new("BTC", 100)


def test_same_timestamp_is_not_new_after_publish() -> None:
    tracker = LastPublishedTracker()
    tracker.mark_published("BTC", 100)
    assert not tracker.is_new("BTC", 100)


def test_newer_timestamp_is_new() -> None:
    tracker = LastPublishedTracker()
    tracker.mark_published("BTC", 100)
    assert tracker.is_new("BTC", 160)


def test_older_timestamp_is_not_new() -> None:
    tracker = LastPublishedTracker()
    tracker.mark_published("BTC", 160)
    assert not tracker.is_new("BTC", 100)


def test_coins_are_tracked_independently() -> None:
    tracker = LastPublishedTracker()
    tracker.mark_published("BTC", 100)
    assert tracker.is_new("ETH", 100)


def test_marking_older_does_not_move_backwards() -> None:
    tracker = LastPublishedTracker()
    tracker.mark_published("BTC", 160)
    tracker.mark_published("BTC", 100)
    assert not tracker.is_new("BTC", 120)


class FakePublisher:
    """Stands in for publish_ticks; records what would be sent and optionally 'delivers' it."""

    def __init__(self, deliver: bool) -> None:
        self.deliver = deliver
        self.batches: list[list[str]] = []

    def __call__(
        self, _producer: Any, _topic: str, ticks: list[PriceTick], tracker: LastPublishedTracker
    ) -> None:
        self.batches.append([t.coin for t in ticks])
        if self.deliver:
            for t in ticks:
                tracker.mark_published(t.coin, t.last_updated_at)


def _payload(btc_ts: int, eth_ts: int) -> dict[str, Any]:
    return {
        "bitcoin": {"usd": 97000.0, "last_updated_at": btc_ts},
        "ethereum": {"usd": 3600.0, "last_updated_at": eth_ts},
    }


def _run(
    monkeypatch: pytest.MonkeyPatch, payloads: list[dict[str, Any]], deliver: bool
) -> FakePublisher:
    publisher = FakePublisher(deliver)
    responses = iter(payloads)
    monkeypatch.setattr(main, "fetch_prices", lambda *_: next(responses))
    monkeypatch.setattr(main, "publish_ticks", publisher)
    tracker = LastPublishedTracker()
    for _ in payloads:
        main.run_cycle(CFG, None, None, tracker, threading.Event())  # type: ignore[arg-type]
    return publisher


def test_run_cycle_publishes_only_changed_coins(monkeypatch: pytest.MonkeyPatch) -> None:
    publisher = _run(
        monkeypatch,
        [_payload(100, 100), _payload(100, 160), _payload(100, 160)],
        deliver=True,
    )
    assert publisher.batches == [["BTC", "ETH"], ["ETH"]]


def test_failed_delivery_is_retried_next_cycle(monkeypatch: pytest.MonkeyPatch) -> None:
    publisher = _run(monkeypatch, [_payload(100, 100), _payload(100, 100)], deliver=False)
    assert publisher.batches == [["BTC", "ETH"], ["BTC", "ETH"]]


def test_run_cycle_does_nothing_when_fetch_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    publisher = FakePublisher(deliver=True)
    monkeypatch.setattr(main, "fetch_prices", lambda *_: None)
    monkeypatch.setattr(main, "publish_ticks", publisher)
    main.run_cycle(CFG, None, None, LastPublishedTracker(), threading.Event())  # type: ignore[arg-type]
    assert publisher.batches == []
