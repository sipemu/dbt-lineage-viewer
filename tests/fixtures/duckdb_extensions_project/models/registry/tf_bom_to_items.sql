-- depends_on: {{ ref('bom_header') }}
-- depends_on: {{ ref('bom_component') }}
select * from bom_to_items()
