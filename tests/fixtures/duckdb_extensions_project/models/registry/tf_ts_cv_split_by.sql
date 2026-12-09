select * from ts_cv_split_by('{{ ref("stg_sales") }}', material, week, qty, [DATE '2026-06-01'], 4, MAP{})
