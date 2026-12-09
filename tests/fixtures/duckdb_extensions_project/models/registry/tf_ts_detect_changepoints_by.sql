select * from ts_detect_changepoints_by('{{ ref("stg_sales") }}', material, week, qty, MAP{})
