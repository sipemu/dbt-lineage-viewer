-- depends_on: {{ ref('stg_sales') }}
select status, null_rate, message
from null_rate('stg_sales', 'qty', 0.05)
