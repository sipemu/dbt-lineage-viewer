-- depends_on: {{ ref('bom_items') }}
-- depends_on: {{ ref('goods_movements') }}
select * from infer_predecessors('CP-45')
