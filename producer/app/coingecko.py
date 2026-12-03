"""CoinGecko /simple/price: HTTP fetch with retries, response parsing and validation."""

import logging
import math
import threading
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import requests

from app.config import Config

log = logging.getLogger(__name__)

RETRYABLE_STATUS = {429, 500, 502, 503, 504}
MAX_BACKOFF_SECONDS = 60.0
SOURCE = "coingecko"


@dataclass(frozen=True)
class PriceTick:
    coin: str  # symbol, e.g. "BTC"
    price_usd: float
    last_updated_at: int  # unix seconds, from CoinGecko

    def to_message(self) -> dict[str, Any]:
        event_ts = datetime.fromtimestamp(self.last_updated_at, tz=UTC)
        return {
            "coin": self.coin,
            "price_usd": self.price_usd,
            "event_ts": event_ts.isoformat(),
            "source": SOURCE,
        }


def backoff_delay(attempt: int) -> float:
    """Exponential backoff: 1, 2, 4, 8 ... seconds, capped."""
    return min(2.0**attempt, MAX_BACKOFF_SECONDS)


def retry_after_seconds(header: str | None) -> float | None:
    """Seconds from a Retry-After header in seconds form, capped; None if absent or unparseable."""
    if header is None:
        return None
    try:
        seconds = float(header)
    except ValueError:
        return None
    if seconds < 0:
        return None
    return min(seconds, MAX_BACKOFF_SECONDS)


def _is_valid_price(value: Any) -> bool:
    return (
        isinstance(value, int | float)
        and not isinstance(value, bool)
        and math.isfinite(value)
        and value > 0
    )


def _is_valid_timestamp(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


def parse_prices(payload: Any, coins: dict[str, str]) -> list[PriceTick]:
    """Turn a /simple/price response into ticks. Invalid coins are logged and skipped."""
    if not isinstance(payload, dict):
        log.warning("Unexpected response type %s, skipping", type(payload).__name__)
        return []

    ticks: list[PriceTick] = []
    for coin_id, symbol in coins.items():
        entry = payload.get(coin_id)
        if not isinstance(entry, dict):
            log.warning("No data for %s in response, skipping", coin_id)
            continue
        price = entry.get("usd")
        updated = entry.get("last_updated_at")
        if not _is_valid_price(price):
            log.warning("Invalid price for %s: %r, skipping", coin_id, price)
            continue
        if not _is_valid_timestamp(updated):
            log.warning("Invalid last_updated_at for %s: %r, skipping", coin_id, updated)
            continue
        ticks.append(PriceTick(coin=symbol, price_usd=float(price), last_updated_at=updated))
    return ticks


def _request_params(cfg: Config) -> dict[str, str]:
    return {
        "ids": ",".join(cfg.coins),
        "vs_currencies": "usd",
        "include_last_updated_at": "true",
    }


def fetch_prices(session: requests.Session, cfg: Config, stop: threading.Event) -> Any | None:
    """GET /simple/price with retries. Returns decoded JSON, or None if every attempt failed."""
    url = f"{cfg.coingecko_base_url}/simple/price"
    for attempt in range(cfg.http_max_retries + 1):
        if stop.is_set():
            return None
        delay = backoff_delay(attempt)
        try:
            response = session.get(url, params=_request_params(cfg), timeout=cfg.http_timeout)
        except requests.RequestException as exc:
            log.warning("CoinGecko request failed (attempt %d): %s", attempt + 1, exc)
        else:
            if response.status_code == 200:
                try:
                    return response.json()
                except ValueError:
                    log.warning("CoinGecko returned invalid JSON, skipping this cycle")
                    return None
            if response.status_code not in RETRYABLE_STATUS:
                log.error("CoinGecko returned HTTP %d, not retrying", response.status_code)
                return None
            if response.status_code == 429:
                delay = retry_after_seconds(response.headers.get("Retry-After")) or delay
                log.warning("CoinGecko rate limit (429), waiting %.0fs", delay)
            else:
                log.warning(
                    "CoinGecko returned HTTP %d (attempt %d)", response.status_code, attempt + 1
                )
        if attempt < cfg.http_max_retries:
            stop.wait(delay)
    log.error(
        "CoinGecko fetch failed after %d attempts, skipping this cycle", cfg.http_max_retries + 1
    )
    return None
