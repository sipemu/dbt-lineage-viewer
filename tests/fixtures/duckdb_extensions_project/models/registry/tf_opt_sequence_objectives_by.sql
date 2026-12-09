select * from opt_sequence_objectives_by('{{ ref("opt_sequence_items") }}', 'item', '{{ ref("opt_setups") }}', group_col := 'grp')
