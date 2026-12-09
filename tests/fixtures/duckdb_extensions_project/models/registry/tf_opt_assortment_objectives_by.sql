select * from opt_assortment_objectives_by('{{ ref("opt_items") }}', 'id', 'margin', 'demand', '{{ ref("opt_substitution") }}', 2, demand_on_delist := 'recapture', group_col := 'grp')
