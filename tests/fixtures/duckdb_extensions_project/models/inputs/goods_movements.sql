-- Weekly goods issues of the established pumps (material_id, movement_date,
-- quantity), under anofox_similarity's default name.
select m.material_id, date '2025-01-06' + to_weeks(cast(w as integer)) as movement_date,
       (m.base + w % 5)::double as quantity
from (values ('CP-30', 20), ('CP-40', 30), ('CP-50', 25)) m(material_id, base), range(80) r(w)
