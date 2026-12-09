select * from opt_knapsack_md_by('{{ ref("opt_dims") }}', 'id', 'dim', 'value', 'amount', '{{ ref("opt_capacities") }}', group_col := 'grp')
