from datetime import datetime, timezone

import pytest

from stream.sink import INSERT_SQL, to_price_row, to_price_rows

TS = datetime(2026, 12, 3, 20, 0, 0)


def row(coin="BTC", price=59000.5, ts=TS):
    return {"coin": coin, "price_usd": price, "ts": ts}


def test_valid_row_gets_utc_and_normalized_coin():
    assert to_price_row(row(coin=" btc ")) == (TS.replace(tzinfo=timezone.utc), "BTC", 59000.5)


def test_aware_timestamp_is_kept():
    ts = datetime(2026, 12, 3, 20, 0, tzinfo=timezone.utc)
    assert to_price_row(row(ts=ts))[0] == ts


def test_int_price_becomes_float():
    assert to_price_row(row(price=3))[2] == 3.0


@pytest.mark.parametrize("price", [None, 0, -1.5, float("nan"), float("inf"), True, "100"])
def test_invalid_price_is_dropped(price):
    assert to_price_row(row(price=price)) is None


@pytest.mark.parametrize("coin", [None, "", "   ", 42])
def test_invalid_coin_is_dropped(coin):
    assert to_price_row(row(coin=coin)) is None


@pytest.mark.parametrize("ts", [None, "2026-12-03T20:00:00+00:00", 1796328000])
def test_invalid_timestamp_is_dropped(ts):
    assert to_price_row(row(ts=ts)) is None


def test_to_price_rows_counts_dropped():
    valid, dropped = to_price_rows([row(), row(price=None), row(coin="ETH"), row(ts=None)])
    assert [r[1] for r in valid] == ["BTC", "ETH"]
    assert dropped == 2


def test_empty_batch():
    assert to_price_rows([]) == ([], 0)


def test_insert_is_idempotent():
    assert "ON CONFLICT (coin, ts) DO NOTHING" in INSERT_SQL
