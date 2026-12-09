-- SAP material master (MARA) and descriptions (MAKT), a few rows.
select * from (values ('CP-45', 'FERT', 'PUMPS', '20250101', '', '100'), ('SEAL-40', 'ROH', 'SEALS', '20240301', '', '100'))
  t(matnr, mtart, matkl, ersda, lvorm, mandt)
