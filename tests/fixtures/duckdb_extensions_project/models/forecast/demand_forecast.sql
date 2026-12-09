-- 4-week forecast per material with a 90% interval.
-- depends_on: {{ ref('weekly_filled') }}
select *
from ts_forecast_by('weekly_filled', material, week, qty, 'AutoETS', 4, '1w', MAP{'confidence_level': '0.9'})
