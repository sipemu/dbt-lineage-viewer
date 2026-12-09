select * from opt_mckp_by('{{ ref("opt_options") }}', 'unit', 'option', 'value', 'cost', budget := 5.0, group_col := 'grp')
