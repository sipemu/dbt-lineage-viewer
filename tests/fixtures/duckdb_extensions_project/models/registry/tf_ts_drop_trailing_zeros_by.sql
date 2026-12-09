select * from ts_drop_trailing_zeros_by('{{ ref("stg_sales") }}', material, week, qty)
