-- Fill missing weeks per material before forecasting.
select * from ts_fill_gaps_by('{{ ref("stg_sales") }}', material, week, qty, '1w')
