"""Write micro-batches to TimescaleDB: validate rows, then insert idempotently."""

from __future__ import annotations

import logging
import math
import time
from collections.abc import Iterable
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

from psycopg.conninfo import make_conninfo
from psycopg_pool import ConnectionPool, PoolTimeout

from stream.alerts import ALERT_SQL, AlertRule, alert_params
from stream.config import Config

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

log = logging.getLogger(__name__)

# Kafka delivery is at-least-once (producer restarts, Spark batch replays).
# ON CONFLICT makes replays harmless: the same (coin, ts) is stored once.
INSERT_SQL = (
    "INSERT INTO prices (ts, coin, price_usd) VALUES (%s, %s, %s) ON CONFLICT (coin, ts) DO NOTHING"
)
POOL_WAIT_SECONDS = 10.0
MAX_BACKOFF_SECONDS = 60.0

PriceRow = tuple[datetime, str, float]


def _is_valid_price(value: Any) -> bool:
    return (
        isinstance(value, int | float)
        and not isinstance(value, bool)
        and math.isfinite(value)
        and value > 0
    )


def to_price_row(row: Any) -> PriceRow | None:
    """One parsed Kafka message -> (ts, coin, price_usd), or None if invalid."""
    coin, price, ts = row["coin"], row["price_usd"], row["ts"]
    if not isinstance(coin, str) or not coin.strip():
        return None
    if not _is_valid_price(price):
        return None
    if not isinstance(ts, datetime):
        return None
    if ts.tzinfo is None:  # Spark returns naive datetimes in the session time zone (UTC)
        ts = ts.replace(tzinfo=timezone.utc)
    return ts, coin.strip().upper(), float(price)


def to_price_rows(rows: Iterable[Any]) -> tuple[list[PriceRow], int]:
    """Valid rows, and how many were dropped."""
    valid: list[PriceRow] = []
    dropped = 0
    for row in rows:
        price_row = to_price_row(row)
        if price_row is None:
            dropped += 1
        else:
            valid.append(price_row)
    return valid, dropped


def open_pool(cfg: Config) -> ConnectionPool:
    """Open a connection pool, retrying with backoff until TimescaleDB answers."""
    conninfo = make_conninfo(
        host=cfg.postgres_host,
        port=cfg.postgres_port,
        dbname=cfg.postgres_db,
        user=cfg.postgres_user,
        password=cfg.postgres_password,
    )
    pool = ConnectionPool(
        conninfo,
        min_size=1,
        max_size=2,
        open=False,
        check=ConnectionPool.check_connection,  # replace dead connections on checkout
        name="timescaledb",
    )
    pool.open()
    attempt = 0
    while True:
        try:
            pool.wait(timeout=POOL_WAIT_SECONDS)
            log.info("Connected to TimescaleDB at %s:%d", cfg.postgres_host, cfg.postgres_port)
            return pool
        except PoolTimeout:
            delay = min(2.0**attempt, MAX_BACKOFF_SECONDS)
            log.warning("TimescaleDB not ready, retrying in %.0fs", delay)
            time.sleep(delay)
            attempt += 1


class PriceSink:
    """foreachBatch target: insert prices, then detect alerts, in one transaction.

    An exception fails the query, so the whole batch is replayed on restart.
    """

    def __init__(self, pool: ConnectionPool, rule: AlertRule) -> None:
        self._pool = pool
        self._rule = rule

    def write_batch(self, batch: DataFrame, batch_id: int) -> None:
        rows, dropped = to_price_rows(batch.collect())
        if dropped:
            log.warning("Batch %d: dropped %d invalid row(s)", batch_id, dropped)
        if not rows:
            return
        with self._pool.connection() as conn, conn.cursor() as cur:
            cur.executemany(INSERT_SQL, rows)
            inserted = cur.rowcount
            cur.execute(ALERT_SQL, alert_params(rows, self._rule))
            alerts = cur.fetchall()
        for coin, alert_type, change_pct, price_usd, ts in alerts:
            log.warning(
                "ALERT %s %s %+.2f%% in %d min, price %s at %s",
                coin,
                alert_type,
                change_pct,
                self._rule.window_minutes,
                price_usd,
                ts.isoformat(),
            )
        log.info(
            "Batch %d: %d row(s), %d inserted, %d duplicate(s) skipped",
            batch_id,
            len(rows),
            inserted,
            len(rows) - inserted,
        )
