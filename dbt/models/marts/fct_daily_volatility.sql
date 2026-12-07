-- Gold: daily price summary and volatility per coin (UTC days).
-- volatility_pct = standard deviation of the ~1-minute returns, in percent. Returns across a
-- gap longer than 3 minutes (pipeline down) are excluded, so downtime does not fake volatility.
with ordered as (
    select
        coin,
        trade_date,
        ts,
        price_usd,
        lag(price_usd) over w as prev_price,
        ts - lag(ts) over w as gap
    from {{ ref('stg_prices') }}
    window w as (partition by coin, trade_date order by ts)
),

daily as (
    select
        coin,
        trade_date,
        (array_agg(price_usd order by ts))[1] as open,
        max(price_usd) as high,
        min(price_usd) as low,
        (array_agg(price_usd order by ts desc))[1] as close,
        stddev_samp(price_usd / prev_price - 1) filter (where gap <= interval '3 minutes')
            as return_stddev,
        count(*) as n_points
    from ordered
    group by coin, trade_date
)

select
    coin,
    trade_date,
    open,
    high,
    low,
    close,
    round(100 * (close / open - 1), 4) as change_pct,
    round(100 * (high - low) / open, 4) as range_pct,
    round(100 * return_stddev, 6) as volatility_pct,
    n_points,
    -- Share of the day's minutes with a price (CoinGecko updates about once a minute).
    round(least(100.0, 100.0 * n_points / 1440), 1) as coverage_pct
from daily
