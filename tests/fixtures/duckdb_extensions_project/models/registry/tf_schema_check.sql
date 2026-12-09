select * from schema_check('{{ ref("stg_sales") }}', ['qty', 'price'])
