select * from ts_drop_leading_zeros_by('{{ ref("stg_sales") }}', material, week, qty)
