select * from ts_fill_forward_by('{{ ref("stg_sales") }}', material, week, qty, DATE '2026-09-01', '1w')
