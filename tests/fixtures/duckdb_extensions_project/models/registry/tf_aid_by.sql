select * from aid_by('{{ ref("stg_sales") }}', material, qty, NULL)
