select * from aid_anomaly_by('{{ ref("stg_sales") }}', material, week, qty, NULL)
