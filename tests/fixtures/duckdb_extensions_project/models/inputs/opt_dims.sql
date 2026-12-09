select * from (values
  ('g1', 'a', 'w', 2.0, 3.0), ('g1', 'a', 'v', 1.0, 3.0), ('g1', 'b', 'w', 3.0, 4.0), ('g1', 'b', 'v', 1.0, 4.0)
) t(grp, id, dim, amount, value)
