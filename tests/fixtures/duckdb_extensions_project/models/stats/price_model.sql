-- Price and promotion effect on weekly quantity, per material.
-- depends_on: {{ ref('sales_clean') }}
select *
from ols_fit_predict_by('sales_clean', material, qty, [price, promo], {'intercept': true})
