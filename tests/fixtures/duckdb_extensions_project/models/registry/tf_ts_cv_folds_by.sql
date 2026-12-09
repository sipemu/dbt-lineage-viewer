select * from ts_cv_folds_by('{{ ref("stg_sales") }}', material, week, qty, 2, 4, MAP{})
