"""Container healthcheck: healthy if the poll loop wrote its heartbeat recently enough."""

import sys
import time
from pathlib import Path

from app.coingecko import backoff_delay
from app.config import Config, ConfigError, load_config
from app.kafka_io import FLUSH_TIMEOUT_SECONDS

MARGIN_SECONDS = 30.0


def max_heartbeat_age(cfg: Config) -> float:
    """Longest a healthy cycle can take: wait + every HTTP attempt and backoff + flush."""
    attempts = cfg.http_max_retries + 1
    http_budget = attempts * cfg.http_timeout + sum(
        backoff_delay(a) for a in range(cfg.http_max_retries)
    )
    return cfg.fetch_interval + http_budget + FLUSH_TIMEOUT_SECONDS + MARGIN_SECONDS


def main() -> int:
    try:
        cfg = load_config()
        age = time.time() - Path(cfg.heartbeat_file).stat().st_mtime
    except (ConfigError, OSError):
        return 1
    return 0 if age <= max_heartbeat_age(cfg) else 1


if __name__ == "__main__":
    sys.exit(main())
