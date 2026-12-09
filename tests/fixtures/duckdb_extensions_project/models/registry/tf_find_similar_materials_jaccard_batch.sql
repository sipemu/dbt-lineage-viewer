-- depends_on: {{ ref('bom_items') }}
select * from find_similar_materials_jaccard(3, materials_table := '{{ ref("new_products") }}')
