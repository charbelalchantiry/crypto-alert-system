import math

import pytest

from app.coingecko import PriceTick, backoff_delay, parse_prices, retry_after_seconds

COINS = {"bitcoin": "BTC", "ethereum": "ETH", "ripple": "XRP"}

VALID_PAYLOAD = {
    "bitcoin": {"usd": 97123.45, "last_updated_at": 1764700000},
    "ethereum": {"usd": 3650, "last_updated_at": 1764700010},
    "ripple": {"usd": 2.31, "last_updated_at": 1764700020},
}


def test_parses_all_coins_with_symbols() -> None:
    ticks = parse_prices(VALID_PAYLOAD, COINS)
    assert ticks == [
        PriceTick(coin="BTC", price_usd=97123.45, last_updated_at=1764700000),
        PriceTick(coin="ETH", price_usd=3650.0, last_updated_at=1764700010),
        PriceTick(coin="XRP", price_usd=2.31, last_updated_at=1764700020),
    ]


def test_integer_price_becomes_float() -> None:
    (eth,) = parse_prices({"ethereum": VALID_PAYLOAD["ethereum"]}, {"ethereum": "ETH"})
    assert isinstance(eth.price_usd, float)


def test_message_format() -> None:
    tick = PriceTick(coin="BTC", price_usd=97123.45, last_updated_at=1764700000)
    assert tick.to_message() == {
        "coin": "BTC",
        "price_usd": 97123.45,
        "event_ts": "2025-12-02T18:26:40+00:00",
        "source": "coingecko",
    }


def test_missing_coin_is_skipped_others_kept() -> None:
    payload = {k: v for k, v in VALID_PAYLOAD.items() if k != "ethereum"}
    assert [t.coin for t in parse_prices(payload, COINS)] == ["BTC", "XRP"]


@pytest.mark.parametrize(
    "bad_price",
    [None, "97000", True, 0, -1.5, math.nan, math.inf],
)
def test_invalid_price_is_skipped(bad_price: object) -> None:
    payload = {**VALID_PAYLOAD, "bitcoin": {"usd": bad_price, "last_updated_at": 1764700000}}
    assert [t.coin for t in parse_prices(payload, COINS)] == ["ETH", "XRP"]


@pytest.mark.parametrize("bad_ts", [None, "1764700000", 1764700000.5, 0, -5, True])
def test_invalid_timestamp_is_skipped(bad_ts: object) -> None:
    payload = {**VALID_PAYLOAD, "ripple": {"usd": 2.31, "last_updated_at": bad_ts}}
    assert [t.coin for t in parse_prices(payload, COINS)] == ["BTC", "ETH"]


def test_missing_timestamp_is_skipped() -> None:
    payload = {**VALID_PAYLOAD, "ripple": {"usd": 2.31}}
    assert [t.coin for t in parse_prices(payload, COINS)] == ["BTC", "ETH"]


@pytest.mark.parametrize("payload", [None, [], "error", 42, {"status": {"error_code": 429}}])
def test_unusable_payload_returns_nothing(payload: object) -> None:
    assert parse_prices(payload, COINS) == []


def test_non_dict_entry_is_skipped() -> None:
    payload = {**VALID_PAYLOAD, "bitcoin": [97123.45]}
    assert [t.coin for t in parse_prices(payload, COINS)] == ["ETH", "XRP"]


def test_backoff_is_exponential_and_capped() -> None:
    assert [backoff_delay(a) for a in range(4)] == [1, 2, 4, 8]
    assert backoff_delay(20) == 60


@pytest.mark.parametrize(
    ("header", "expected"),
    [("30", 30.0), ("0", 0.0), ("600", 60.0), (None, None), ("soon", None), ("-1", None)],
)
def test_retry_after_header(header: str | None, expected: float | None) -> None:
    assert retry_after_seconds(header) == expected
