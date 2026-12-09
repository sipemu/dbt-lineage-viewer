select * from ts_stationarity_by('{{ ref("stg_sales") }}', material, week, qty)
