select * from ts_detect_periods_by('{{ ref("stg_sales") }}', material, week, qty, MAP{})
