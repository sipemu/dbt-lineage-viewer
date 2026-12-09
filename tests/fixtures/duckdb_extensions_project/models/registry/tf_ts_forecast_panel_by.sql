select * from ts_forecast_panel_by('{{ ref("stg_sales") }}', material, week, qty, 'GlobalETS', 4, '1w', MAP{})
