select * from distinct_count('{{ ref("stg_sales") }}', 'material', 1, 10)
