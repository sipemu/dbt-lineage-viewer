select * from opt_wave_objectives_by('{{ ref("opt_items") }}', 'id', 'kg', 'prio', 5.0, group_col := 'grp')
