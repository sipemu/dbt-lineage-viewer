-- depends_on: {{ ref('bom_header') }}
-- depends_on: {{ ref('bom_component') }}
select * from bom_where_used('SEAL-40')
