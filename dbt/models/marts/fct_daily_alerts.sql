-- Gold: alert counts per coin and UTC day.
select
    coin,
    trade_date,
    count(*) filter (where alert_type = 'SPIKE') as spikes,
    count(*) filter (where alert_type = 'DROP') as drops,
    max(abs(change_pct)) as max_abs_change_pct
from {{ ref('stg_alerts') }}
group by coin, trade_date
