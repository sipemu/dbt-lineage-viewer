-- The long alias, without a group column, with data as a '(SELECT ...)' string.
select * from anofox_optimize_knapsack_by('(select * from {{ ref("opt_items") }} where grp = ''g1'')', 'id', 'value', 'kg', 5.0)
