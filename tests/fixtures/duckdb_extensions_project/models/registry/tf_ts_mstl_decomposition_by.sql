select * from ts_mstl_decomposition_by('{{ ref("stg_sales") }}', material, week, qty, MAP{})
