select * from ts_drop_edge_zeros_by('{{ ref("stg_sales") }}', material, week, qty)
