select * from isotonic_fit_predict_by('{{ ref("stg_sales") }}', material, qty, price, {'increasing': true})
