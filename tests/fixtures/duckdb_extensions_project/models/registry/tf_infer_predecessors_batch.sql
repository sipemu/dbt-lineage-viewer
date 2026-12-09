select * from infer_predecessors(movements_table := '{{ ref("goods_movements") }}', bom_table := '{{ ref("bom_items") }}', materials_table := '{{ ref("new_products") }}')
