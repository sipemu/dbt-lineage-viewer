-- Inputs of the anofox_optimize macros.
select * from (values
  ('g1', 'a', 3.0, 2.0, 1.5, 5.0, 1), ('g1', 'b', 4.0, 3.0, 2.0, 3.0, 2), ('g1', 'c', 2.0, 1.0, 1.0, 4.0, 1),
  ('g2', 'a', 5.0, 4.0, 2.5, 2.0, 2), ('g2', 'd', 1.0, 1.0, 0.5, 6.0, 1)
) t(grp, id, value, kg, margin, demand, prio)
