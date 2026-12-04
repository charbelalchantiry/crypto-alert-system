"""Integration tests for ALERT_SQL against a real PostgreSQL.

Skipped unless TEST_DATABASE_URL points to an empty, disposable database, e.g.
TEST_DATABASE_URL=postgresql://crypto:crypto@localhost:5433/crypto_test
The schema comes from db/init.sql (TimescaleDB-only statements are skipped, so plain
PostgreSQL works too).
"""

import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from stream.alerts import ALERT_SQL, AlertRule, alert_params
from stream.sink import INSERT_SQL

psycopg = pytest.importorskip("psycopg")

DB_URL = os.environ.get("TEST_DATABASE_URL")
pytestmark = pytest.mark.skipif(not DB_URL, reason="TEST_DATABASE_URL not set")

INIT_SQL = Path(__file__).resolve().parents[2] / "db" / "init.sql"
TIMESCALE_ONLY = ("timescaledb", "create_hypertable", "add_retention_policy")
RULE = AlertRule(window_minutes=15, threshold_pct=0.5, max_gap_seconds=180)
T0 = datetime(2026, 12, 4, 12, 0, tzinfo=timezone.utc)


def schema_statements() -> list[str]:
    statements = [s.strip() for s in INIT_SQL.read_text(encoding="utf-8").split(";")]
    body = [
        "\n".join(line for line in s.splitlines() if not line.lstrip().startswith("--"))
        for s in statements
    ]
    return [s for s in body if s.strip() and not any(k in s.lower() for k in TIMESCALE_ONLY)]


@pytest.fixture
def cur():
    with psycopg.connect(DB_URL) as conn, conn.cursor() as cursor:
        cursor.execute("DROP TABLE IF EXISTS alerts, prices")
        for statement in schema_statements():
            cursor.execute(statement)
        yield cursor
        conn.rollback()


def at(minute: float) -> datetime:
    return T0 + timedelta(minutes=minute)


def history(cur, coin="BTC", minutes=range(0, 20), price=100.0):
    rows = [(at(m), coin, price) for m in minutes]
    cur.executemany(INSERT_SQL, rows)


def new_batch(cur, rows, rule=RULE):
    """What PriceSink does: insert the batch, then run alert detection."""
    cur.executemany(INSERT_SQL, rows)
    cur.execute(ALERT_SQL, alert_params(rows, rule))
    return cur.fetchall()


def test_spike(cur):
    history(cur)
    [(coin, kind, change, price, ts)] = new_batch(cur, [(at(20), "BTC", 101.0)])
    assert (coin, kind, float(change), float(price), ts) == ("BTC", "SPIKE", 1.0, 101.0, at(20))


def test_drop(cur):
    history(cur)
    [(_, kind, change, _, _)] = new_batch(cur, [(at(20), "BTC", 99.0)])
    assert (kind, float(change)) == ("DROP", -1.0)


def test_small_move_no_alert(cur):
    history(cur)
    assert new_batch(cur, [(at(20), "BTC", 100.2)]) == []


def test_exact_threshold_alerts(cur):
    history(cur)
    assert new_batch(cur, [(at(20), "BTC", 100.5)])[0][1] == "SPIKE"


def test_not_enough_history_no_alert(cur):
    history(cur, minutes=range(10, 20))  # only 10 minutes of data
    assert new_batch(cur, [(at(20), "BTC", 110.0)]) == []


def test_gap_in_data_no_alert(cur):
    # Producer down from minute 8 to 13: a 6-minute gap inside the 15-minute window.
    history(cur, minutes=[*range(0, 8), *range(14, 20)])
    assert new_batch(cur, [(at(20), "BTC", 110.0)]) == []


def test_restart_after_downtime_no_alert(cur):
    # v1 bug: first price after hours of downtime looked like a huge spike.
    history(cur, minutes=range(0, 20))
    assert new_batch(cur, [(at(200), "BTC", 120.0)]) == []


def test_cooldown_one_alert_per_window(cur):
    history(cur)
    assert len(new_batch(cur, [(at(20), "BTC", 101.0)])) == 1
    assert new_batch(cur, [(at(21), "BTC", 101.5)]) == []


def test_one_alert_per_coin_and_type_within_a_batch(cur):
    history(cur, minutes=range(0, 21))
    alerts = new_batch(cur, [(at(21), "BTC", 101.0), (at(22), "BTC", 102.0)])
    assert [(a[1], a[4]) for a in alerts] == [("SPIKE", at(21))]


def test_replayed_batch_no_duplicate(cur):
    history(cur)
    batch = [(at(20), "BTC", 101.0)]
    assert len(new_batch(cur, batch)) == 1
    assert new_batch(cur, batch) == []
    cur.execute("SELECT count(*) FROM alerts")
    assert cur.fetchone()[0] == 1


def test_coins_are_independent(cur):
    history(cur, coin="BTC")
    history(cur, coin="ETH", price=50.0)
    alerts = new_batch(cur, [(at(20), "BTC", 100.1), (at(20), "ETH", 49.0)])
    assert [(a[0], a[1]) for a in alerts] == [("ETH", "DROP")]
