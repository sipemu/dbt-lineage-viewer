select * from ts_drop_gappy_by('{{ ref("stg_sales") }}', material, qty, 0.5)
