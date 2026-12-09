-- depends_on: {{ ref('bom_header') }}
-- depends_on: {{ ref('bom_component') }}
select * from bom_explosion_multilevel('CP-45', 3)
