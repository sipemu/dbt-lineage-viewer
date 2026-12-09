select * from ts_classify_seasonality_by('{{ ref("stg_sales") }}', material, week, qty, 13)
