-- depends_on: {{ ref('stg_sales') }}
select material, mean as mean_qty, std_dev as sd_qty, n_gaps
from ts_stats_by(stg_sales, material, week, qty, '1w')
