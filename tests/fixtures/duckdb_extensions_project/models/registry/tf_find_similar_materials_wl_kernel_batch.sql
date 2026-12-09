select * from find_similar_materials_wl_kernel(3, bom_table := '{{ ref("bom_items") }}', materials_table := '{{ ref("new_products") }}')
