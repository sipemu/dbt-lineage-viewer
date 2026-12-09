select * from ts_detrend_by('{{ ref("stg_sales") }}', material, week, qty, 'linear')
