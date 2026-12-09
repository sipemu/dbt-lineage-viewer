-- The primary key must be unique in both tables.
select * from diff_joindiff('{{ ref("sales_stats") }}', '{{ ref("sales_stats") }}', 'material')
