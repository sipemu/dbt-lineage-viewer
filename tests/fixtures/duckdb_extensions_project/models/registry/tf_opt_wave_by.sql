select * from opt_wave_by('{{ ref("opt_items") }}', 'id', 'kg', 'prio', 5.0, group_col := 'grp')
