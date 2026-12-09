-- A group whose regressors are all constant (material C) fails elasticnet;
-- sales_clean drops it.
select * from elasticnet_fit_predict_by('{{ ref("sales_clean") }}', material, qty, [price, promo], {'intercept': true})
