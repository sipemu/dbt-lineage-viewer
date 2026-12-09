-- Default tables bom_items and goods_movements.
-- depends_on: {{ ref('bom_items') }}
-- depends_on: {{ ref('goods_movements') }}
select * from cold_start_analogs('CP-45', 3, min_history_months := 1)
