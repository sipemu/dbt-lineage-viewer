select * from opt_knapsack_objectives_by('{{ ref("opt_items") }}', 'id', 'value', 'kg', 5.0, group_col := 'grp')
