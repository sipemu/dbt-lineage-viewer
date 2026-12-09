select * from opt_portfolio_by('{{ ref("opt_assets") }}', 'id', 'ret', '{{ ref("opt_covariance") }}', 2, 0.8, group_col := 'grp')
