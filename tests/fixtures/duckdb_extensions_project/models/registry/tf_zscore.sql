select * from zscore('{{ ref("stg_sales") }}', 'qty', 3.0)
