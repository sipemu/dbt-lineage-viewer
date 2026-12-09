select * from ts_fill_nulls_backward_by('{{ ref("stg_sales") }}', material, week, qty)
