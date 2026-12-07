-- Gold: hourly OHLC candles per coin.
-- Incremental: each run recomputes only the latest hour already in the table (it may have
-- been partial) and everything after it.
{{
    config(
        materialized='incremental',
        unique_key=['coin', 'hour_start'],
        incremental_strategy='delete+insert'
    )
}}

with prices as (
    select *
    from {{ ref('stg_prices') }}
    {% if is_incremental() %}
    where hour_start >= (select coalesce(max(hour_start), '-infinity') from {{ this }})
    {% endif %}
)

select
    coin,
    hour_start,
    (array_agg(price_usd order by ts))[1] as open,
    max(price_usd) as high,
    min(price_usd) as low,
    (array_agg(price_usd order by ts desc))[1] as close,
    count(*) as n_points,
    min(ts) as first_ts,
    max(ts) as last_ts
from prices
group by coin, hour_start
