select * from ts_forecast_exog_by('{{ ref("stg_sales") }}', material, week, qty, ['price'], '{{ ref("future_prices") }}', week, ['price'], '1w', 'AutoARIMA', 4, MAP{})
