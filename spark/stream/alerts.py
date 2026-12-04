"""Event-time alerts: % change of each new price vs. the price one window earlier.

Runs inside each micro-batch, in the same transaction as the price insert, using the
price history already in TimescaleDB as state. That keeps the Spark job stateless:
a restart or a replayed batch gives the same result, and the UNIQUE constraint on
alerts makes the insert idempotent.

Rules:
- Reference price: the latest price at or before (ts - window), but no older than
  (ts - window - max_gap). No reference -> no alert.
- Gap guard: if any two consecutive prices between the reference and the new price are
  more than max_gap apart (producer or source was down), no alert.
- Cooldown: at most one alert per coin and type per window.
"""

from dataclasses import dataclass
from datetime import datetime
from typing import Any

ALERT_SQL = """
WITH params AS (
    SELECT make_interval(mins => %(window_minutes)s::int) AS win,
           make_interval(secs => %(max_gap_seconds)s::double precision) AS max_gap,
           %(threshold_pct)s::numeric AS threshold
),
new_points AS (
    SELECT *
    FROM unnest(%(coins)s::text[], %(ts)s::timestamptz[], %(prices)s::numeric[])
        AS t(coin, ts, price_usd)
),
evaluated AS (
    SELECT n.coin, n.ts, n.price_usd,
           (n.price_usd - ref.price_usd) / ref.price_usd * 100 AS change_pct
    FROM new_points n
    CROSS JOIN params
    JOIN LATERAL (
        SELECT p.ts, p.price_usd
        FROM prices p
        WHERE p.coin = n.coin
          AND p.ts <= n.ts - params.win
          AND p.ts >= n.ts - params.win - params.max_gap
        ORDER BY p.ts DESC
        LIMIT 1
    ) ref ON true
    WHERE NOT EXISTS (
        SELECT 1
        FROM (
            SELECT p.ts - lag(p.ts) OVER (ORDER BY p.ts) AS gap
            FROM prices p
            WHERE p.coin = n.coin AND p.ts BETWEEN ref.ts AND n.ts
        ) gaps
        WHERE gaps.gap > params.max_gap
    )
),
candidates AS (
    SELECT DISTINCT ON (coin, alert_type) *
    FROM (
        SELECT e.*,
               CASE WHEN e.change_pct >= params.threshold THEN 'SPIKE'
                    WHEN e.change_pct <= -params.threshold THEN 'DROP'
               END AS alert_type
        FROM evaluated e
        CROSS JOIN params
    ) typed
    WHERE alert_type IS NOT NULL
    ORDER BY coin, alert_type, ts
)
INSERT INTO alerts (coin, alert_type, change_pct, window_minutes, price_usd, ts)
SELECT c.coin, c.alert_type, round(c.change_pct, 4), %(window_minutes)s::int, c.price_usd, c.ts
FROM candidates c
CROSS JOIN params
WHERE NOT EXISTS (
    SELECT 1
    FROM alerts a
    WHERE a.coin = c.coin
      AND a.alert_type = c.alert_type
      AND a.window_minutes = %(window_minutes)s::int
      AND a.ts > c.ts - params.win
      AND a.ts <= c.ts
)
ON CONFLICT ON CONSTRAINT alerts_unique DO NOTHING
RETURNING coin, alert_type, change_pct, price_usd, ts
"""


@dataclass(frozen=True)
class AlertRule:
    window_minutes: int
    threshold_pct: float
    max_gap_seconds: int


def alert_params(rows: list[tuple[datetime, str, float]], rule: AlertRule) -> dict[str, Any]:
    """Query parameters for ALERT_SQL from this batch's (ts, coin, price_usd) rows."""
    return {
        "coins": [coin for _, coin, _ in rows],
        "ts": [ts for ts, _, _ in rows],
        "prices": [price for _, _, price in rows],
        "window_minutes": rule.window_minutes,
        "threshold_pct": rule.threshold_pct,
        "max_gap_seconds": rule.max_gap_seconds,
    }
