select * from ts_fill_nulls_const_by('{{ ref("stg_sales") }}', material, week, qty, 0)
