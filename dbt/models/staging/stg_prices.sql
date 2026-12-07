-- Silver: typed prices with UTC time buckets.
select
    coin,
    ts,
    price_usd,
    ingested_at,
    date_trunc('hour', ts, 'UTC') as hour_start,
    (ts at time zone 'UTC')::date as trade_date
from {{ source('bronze', 'prices') }}
where price_usd > 0
