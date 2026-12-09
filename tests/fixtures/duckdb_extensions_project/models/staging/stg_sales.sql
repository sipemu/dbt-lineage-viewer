select
    material,
    week,
    qty,
    price,
    promo
from {{ ref('sales') }}
