"""All streaming-job configuration, read from environment variables only."""

import logging
import os
from dataclasses import dataclass, field

STARTING_OFFSETS = {"earliest", "latest"}


class ConfigError(Exception):
    """Raised when a required environment variable is missing or invalid."""


@dataclass(frozen=True)
class Config:
    kafka_bootstrap_servers: str
    kafka_topic: str
    starting_offsets: str
    trigger_seconds: int
    checkpoint_dir: str
    postgres_host: str
    postgres_port: int
    postgres_db: str
    postgres_user: str
    postgres_password: str = field(repr=False)
    alert_window_minutes: int = 15
    alert_threshold_pct: float = 2.0
    alert_max_gap_seconds: int = 180
    heartbeat_file: str = ""
    log_level: str = "INFO"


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


def _require_choice(name: str, choices: set[str]) -> str:
    value = _require(name).lower()
    if value not in choices:
        raise ConfigError(f"{name} must be one of {sorted(choices)}, got {value!r}")
    return value


def load_config() -> Config:
    return Config(
        kafka_bootstrap_servers=_require("KAFKA_BOOTSTRAP_SERVERS"),
        kafka_topic=_require("KAFKA_TOPIC"),
        starting_offsets=_require_choice("STARTING_OFFSETS", STARTING_OFFSETS),
        trigger_seconds=_require_int("TRIGGER_SECONDS", 1),
        checkpoint_dir=_require("CHECKPOINT_DIR"),
        postgres_host=_require("POSTGRES_HOST"),
        postgres_port=_require_int("POSTGRES_PORT", 1),
        postgres_db=_require("POSTGRES_DB"),
        postgres_user=_require("POSTGRES_USER"),
        postgres_password=_require("POSTGRES_PASSWORD"),
        alert_window_minutes=_require_int("ALERT_WINDOW_MINUTES", 1),
        alert_threshold_pct=_require_float("ALERT_THRESHOLD_PCT", 0.01),
        alert_max_gap_seconds=_require_int("ALERT_MAX_GAP_SECONDS", 1),
        heartbeat_file=_require("HEARTBEAT_FILE"),
        log_level=_require("LOG_LEVEL").upper(),
    )


def setup_logging(level: str) -> None:
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
