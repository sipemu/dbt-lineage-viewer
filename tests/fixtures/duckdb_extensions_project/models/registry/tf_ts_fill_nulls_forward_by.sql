select * from ts_fill_nulls_forward_by('{{ ref("stg_sales") }}', material, week, qty)
