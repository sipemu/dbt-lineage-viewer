-- Constant series carry no signal for the price model.
-- depends_on: {{ ref('stg_sales') }}
select * from ts_drop_constant_by('stg_sales', material, qty)
