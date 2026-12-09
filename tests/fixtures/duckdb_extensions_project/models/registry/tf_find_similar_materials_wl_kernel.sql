-- depends_on: {{ ref('bom_items') }}
select * from find_similar_materials_wl_kernel('CP-45', 3)
