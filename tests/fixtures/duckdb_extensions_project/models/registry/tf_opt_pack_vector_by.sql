select * from opt_pack_vector_by('{{ ref("opt_dims") }}', 'id', 'dim', 'amount', '{{ ref("opt_capacities") }}', group_col := 'grp')
