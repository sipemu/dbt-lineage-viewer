select * from ts_drop_zeros_by('{{ ref("stg_sales") }}', material, qty)
