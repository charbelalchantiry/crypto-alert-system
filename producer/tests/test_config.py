import pytest

from app.config import ConfigError, parse_coins


def test_parse_coins() -> None:
    assert parse_coins("bitcoin:BTC, ethereum:eth ,ripple:XRP") == {
        "bitcoin": "BTC",
        "ethereum": "ETH",
        "ripple": "XRP",
    }


@pytest.mark.parametrize("raw", ["bitcoin", "bitcoin:", ":BTC", "bitcoin:BTC,,ethereum:ETH"])
def test_parse_coins_rejects_bad_entries(raw: str) -> None:
    with pytest.raises(ConfigError):
        parse_coins(raw)
