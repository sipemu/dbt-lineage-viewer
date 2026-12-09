select * from ts_data_quality_by('{{ ref("stg_sales") }}', material, week, qty, 10, '1w')
