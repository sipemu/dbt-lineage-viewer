with fc as (
    select material, sum(qty_forecast) as qty_next_4w
    from {{ ref('forecast_report') }}
    group by material
)
select
    fc.material,
    fc.qty_next_4w,
    s.mean_qty,
    s.sd_qty,
    fc.qty_next_4w / nullif(4 * s.mean_qty, 0) as growth
from fc
join {{ ref('sales_stats') }} s on s.material = fc.material
