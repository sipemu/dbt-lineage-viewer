select * from isolation_forest('{{ ref("stg_sales") }}', 'qty')
