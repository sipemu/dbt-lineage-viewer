-- Prices for the 4 weeks after the history, per material: the future
-- regressors of ts_forecast_exog_by.
select s.material, max(s.week) + to_weeks(cast(h.i as integer)) as week, avg(s.price) as price
from {{ ref('stg_sales') }} s, range(1, 5) h(i)
group by s.material, h.i
