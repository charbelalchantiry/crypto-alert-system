-- Every candle must satisfy low <= open, close <= high, and low > 0.
select *
from {{ ref('fct_ohlc_hourly') }}
where low <= 0
   or open not between low and high
   or close not between low and high
