-- depends_on: {{ ref('bom_items') }}
-- depends_on: {{ ref('goods_movements') }}
select * from cold_start_analogs(3, materials_table := '{{ ref("new_products") }}', min_history_months := 1)
