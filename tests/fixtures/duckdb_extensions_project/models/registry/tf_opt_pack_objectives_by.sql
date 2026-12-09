select * from opt_pack_objectives_by('{{ ref("opt_items") }}', 'id', 'kg', 5.0, group_col := 'grp')
