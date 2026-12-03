"""All producer configuration, read from environment variables only."""

import logging
import os
from dataclasses import dataclass


class ConfigError(Exception):
    """Raised when a required environment variable is missing or invalid."""


@dataclass(frozen=True)
class Config:
    kafka_bootstrap_servers: str
    kafka_topic: str
    kafka_topic_partitions: int
    kafka_topic_replication_factor: int
    coingecko_base_url: str
    coins: dict[str, str]  # CoinGecko id -> symbol, e.g. {"bitcoin": "BTC"}
    fetch_interval: int
    http_timeout: float
    http_max_retries: int
    heartbeat_file: str
    log_level: str


def _require(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise ConfigError(f"Missing required environment variable: {name}")
    return value


def _require_int(name: str, minimum: int) -> int:
    raw = _require(name)
    try:
        value = int(raw)
    except ValueError as exc:
        raise ConfigError(f"{name} must be an integer, got {raw!r}") from exc
    if value < minimum:
        raise ConfigError(f"{name} must be >= {minimum}, got {value}")
    return value


def _require_float(name: str, minimum: float) -> float:
    raw = _require(name)
    try:
        value = float(raw)
    except ValueError as exc:
        raise ConfigError(f"{name} must be a number, got {raw!r}") from exc
    if value < minimum:
        raise ConfigError(f"{name} must be >= {minimum}, got {value}")
    return value


def parse_coins(raw: str) -> dict[str, str]:
    """Parse "bitcoin:BTC,ethereum:ETH" into {"bitcoin": "BTC", "ethereum": "ETH"}."""
    coins: dict[str, str] = {}
    for item in raw.split(","):
        coin_id, sep, symbol = item.strip().partition(":")
        if not sep or not coin_id.strip() or not symbol.strip():
            raise ConfigError(f"COINS entries must look like 'bitcoin:BTC', got {item!r}")
        coins[coin_id.strip().lower()] = symbol.strip().upper()
    return coins


def load_config() -> Config:
    return Config(
        kafka_bootstrap_servers=_require("KAFKA_BOOTSTRAP_SERVERS"),
        kafka_topic=_require("KAFKA_TOPIC"),
        kafka_topic_partitions=_require_int("KAFKA_TOPIC_PARTITIONS", 1),
        kafka_topic_replication_factor=_require_int("KAFKA_TOPIC_REPLICATION_FACTOR", 1),
        coingecko_base_url=_require("COINGECKO_BASE_URL").rstrip("/"),
        coins=parse_coins(_require("COINS")),
        fetch_interval=_require_int("FETCH_INTERVAL", 1),
        http_timeout=_require_float("HTTP_TIMEOUT", 0.1),
        http_max_retries=_require_int("HTTP_MAX_RETRIES", 0),
        heartbeat_file=_require("HEARTBEAT_FILE"),
        log_level=_require("LOG_LEVEL").upper(),
    )


def setup_logging(level: str) -> None:
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
