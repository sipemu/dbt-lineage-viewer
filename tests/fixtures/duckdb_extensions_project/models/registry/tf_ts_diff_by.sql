select * from ts_diff_by('{{ ref("stg_sales") }}', material, week, qty, 1)
