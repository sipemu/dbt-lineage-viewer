-- Bills of materials as anofox_similarity reads them (parent_id, child_id,
-- quantity), under its default name.
select * from (values
  ('CP-30', 'SEAL-30', 1.0), ('CP-30', 'MOTOR-2K', 1.0), ('CP-30', 'IMPELLER-30', 1.0),
  ('CP-40', 'SEAL-40', 1.0), ('CP-40', 'MOTOR-4K', 1.0), ('CP-40', 'IMPELLER-40', 1.0), ('CP-40', 'SENSOR-P', 1.0),
  ('CP-50', 'SEAL-40', 1.0), ('CP-50', 'MOTOR-4K', 1.0), ('CP-50', 'IMPELLER-50', 1.0), ('CP-50', 'SENSOR-P', 1.0),
  ('CP-45', 'SEAL-40', 1.0), ('CP-45', 'MOTOR-4K', 1.0), ('CP-45', 'IMPELLER-45', 1.0), ('CP-45', 'SENSOR-P', 1.0)
) t(parent_id, child_id, quantity)
