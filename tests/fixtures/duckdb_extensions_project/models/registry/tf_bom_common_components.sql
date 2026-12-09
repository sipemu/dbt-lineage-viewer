-- depends_on: {{ ref('bom_header') }}
-- depends_on: {{ ref('bom_component') }}
select * from bom_common_components('CP-40', 'CP-45')
