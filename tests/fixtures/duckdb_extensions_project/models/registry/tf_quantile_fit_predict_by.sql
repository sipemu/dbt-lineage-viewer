select * from quantile_fit_predict_by('{{ ref("stg_sales") }}', material, qty, [price, promo], {'intercept': true})
