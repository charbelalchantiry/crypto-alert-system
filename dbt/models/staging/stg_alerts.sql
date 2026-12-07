-- Silver: alerts with their UTC trade date.
select
    id as alert_id,
    coin,
    alert_type,
    change_pct,
    window_minutes,
    price_usd,
    ts,
    created_at,
    (ts at time zone 'UTC')::date as trade_date
from {{ source('bronze', 'alerts') }}
