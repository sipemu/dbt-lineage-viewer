select
    material,
    ds as week,
    forecast_step,
    yhat as qty_forecast,
    yhat_upper - yhat_lower as interval_width
from {{ ref('demand_forecast') }}
