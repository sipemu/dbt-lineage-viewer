select * from volume('{{ ref("stg_sales") }}', 1, 1000)
