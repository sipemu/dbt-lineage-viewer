select * from diff_joindiff('{{ ref("stg_sales") }}', '{{ ref("sales_clean") }}', 'material')
