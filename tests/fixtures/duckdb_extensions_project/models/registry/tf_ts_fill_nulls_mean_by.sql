select * from ts_fill_nulls_mean_by('{{ ref("stg_sales") }}', material, week, qty)
