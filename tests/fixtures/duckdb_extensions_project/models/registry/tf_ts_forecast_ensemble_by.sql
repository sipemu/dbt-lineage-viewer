select * from ts_forecast_ensemble_by('{{ ref("stg_sales") }}', material, week, qty, ['AutoETS', 'Naive'], 4, '1w', 'mean', 13)
