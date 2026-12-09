select * from find_similar_materials_jaccard('CP-45', 3, bom_table := '{{ ref("bom_items") }}')
