select * from ts_detect_peaks_by('{{ ref("stg_sales") }}', material, week, qty, MAP{})
