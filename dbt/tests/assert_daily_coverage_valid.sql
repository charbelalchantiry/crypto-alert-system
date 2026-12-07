-- Coverage is a percentage and every day has at least one price.
select *
from {{ ref('fct_daily_volatility') }}
where coverage_pct not between 0 and 100
   or n_points < 1
