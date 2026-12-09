-- Not in dbt-lineage's table-function registry: column lineage stops here.
-- depends_on: {{ ref('stg_sales') }}
select * from ts_features_by('stg_sales', material, week, qty)
