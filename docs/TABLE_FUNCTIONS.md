# Table functions

Some DuckDB extensions take their input table by name, in a table function's arguments:

```sql
select * from ts_forecast_by('{{ ref("weekly_sales") }}', material, week, qty, 'AutoETS', 13, '1w', MAP{})
```

dbt-lineage follows column lineage through such a call when it knows the function: which argument names the input table and which columns the function returns. Those definitions come in **packs**, one per family of extensions, and from the project itself. A project only gets the packs it uses, so a function name like `iqr` or `volume` means nothing special in a project that doesn't load the extension.

Without a definition, a model reading a table function is listed under *Lineage may be incomplete* in the CI report, and its column lineage stops there. The `hidden-dependency` lint rule ([LINT.md](LINT.md#hidden-dependency)) works either way for table names in strings.

## Packs

| Pack | Functions | Used when |
| --- | --- | --- |
| `anofox_forecast` | forecasting, time-series preparation and statistics ([src/packs/anofox_forecast.yml](../src/packs/anofox_forecast.yml)) | a DuckDB target in the project's profile loads the extension |
| `anofox_statistics` | regression fit-and-predict per group, demand classification ([…/anofox_statistics.yml](../src/packs/anofox_statistics.yml)) | ditto |
| `anofox_tabular` | data-quality checks, table diffs ([…/anofox_tabular.yml](../src/packs/anofox_tabular.yml)) | ditto |
| `anofox_similarity` | similar materials on BOMs, cold-start analogs, predecessors, BOM conversion and explosion, SAP materials ([…/anofox_similarity.yml](../src/packs/anofox_similarity.yml)) | ditto |
| `anofox_optimize` | knapsack, packing, assortment, scheduling, sequencing, transport, lot sizing, portfolio ([…/anofox_optimize.yml](../src/packs/anofox_optimize.yml)) | ditto |
| `anofox_scenario` | `scenario_list`, `scenario_diff_summary` ([…/anofox_scenario.yml](../src/packs/anofox_scenario.yml)) | ditto |
| `duckdb` | DuckDB's `query_table` ([src/packs/duckdb.yml](../src/packs/duckdb.yml)) | the project's profile has a DuckDB target |

A pack is used when the project's dbt profile matches it: dbt-lineage reads `profiles.yml` (from `$DBT_PROFILES_DIR`, the project directory, then `~/.dbt`) for the profile `dbt_project.yml` names, and looks at each target's `type` and `extensions` (`- anofox_forecast` or `- {name: anofox_forecast, repo: community}`). A `LOAD` or `INSTALL` of the extension in a `dbt_project.yml` hook counts too.

To choose the packs yourself, list them in `dbt-lineage.yml` next to `dbt_project.yml`; this replaces detection, and `[]` turns all packs off:

```yaml
table_functions:
  packs: [anofox_forecast]
```

The anofox pack is checked in CI against the extensions' community builds: [`scripts/accuracy-duckdb-ext/run.sh`](../scripts/accuracy-duckdb-ext/run.sh) builds a model per function ([`tests/fixtures/duckdb_extensions_project`](../tests/fixtures/duckdb_extensions_project)) on DuckDB 1.5.6, the oldest version the extensions support, and compares the columns DuckDB creates with what dbt-lineage infers, on changes to the pack and weekly. dbt v2's DuckDB driver (1.5.4 as of dbt 2.0.17) is older than that, so the script builds the models with the DuckDB CLI and uses dbt only to parse the project.

## Your own functions

Declare a project's own table functions (an in-house extension, a table macro) in `dbt-lineage.yml`, in the format packs use:

```yaml
table_functions:
  functions:
    # risk_scores(source, id_col, value_col): the input rows plus a score.
    - names: [risk_scores]
      output:
        - input
        - {computed: [score, band], from: [2]}
```

### Tables a function reads by convention

Some functions read fixed tables without being told: `cold_start_analogs('CP-45', 5)` reads `bom_items` and `goods_movements`. Declare those with `reads`; `output` can be left out when the columns aren't known (column lineage then stops at the call, as for an unknown function):

```yaml
table_functions:
  functions:
    - names: [cold_start_analogs]
      tables: []                      # no argument names a table
      reads: [bom_items, goods_movements]
```

`lint` then reports a model calling the function without a `ref()` to those tables (`hidden-dependency`).

## Computed table names

When a known function's input argument is neither a string nor an identifier (`ts_forecast_by(getvariable('t'), ...)`, `query_table('stg_' || x)`), the table is named at run time: neither dbt nor dbt-lineage sees it. Such models are listed as lineage gaps (*input table computed at run time*).

## Format

Each entry describes functions with the same shape of output; it needs `output`, `reads` or both:

| Key | Meaning |
| --- | --- |
| `names` | function names (any case) |
| `tables` | the arguments naming the relations read, by position (from 0) or name (`bom_table`); default `[0]`. Column arguments and `input` refer to the first |
| `defaults` | the table a named table argument reads when it's left out: `{bom_table: bom_items}`. Such a call reads that table by convention, which `lint` checks like a table named in the SQL |
| `when` | this form applies to calls with these named arguments, for a form with other output columns (`when: [materials_table]` for a batch form) |
| `output` | the columns returned, in order (below); without it, column lineage stops at the call |
| `reads` | tables the function reads without being told, by name |
| `ci` | pack files only: `false` when CI can't build the function (missing from the builds it installs) |

`output` lists, in order:

| Entry | Columns |
| --- | --- |
| `input` | every column of the input relation, unchanged |
| `{arg: 1}` | the column(s) argument 1 names (`material`, `'material'`, `[a, b]`), under their own names; arguments by name too (`{arg: group_col}`), none when it's left out |
| `{as: ds, arg: 2}` | a column `ds` holding the column argument 2 names |
| `{as: parent_id, column: header_table.parent_material_id}` | a column `parent_id` holding a fixed column of the table an argument names (by name or position: `0.matnr`) |
| `{computed: [yhat, yhat_lower], from: [3], columns: [bom_table.child_id]}` | new columns computed from the columns arguments name (`from`) and fixed input columns (`columns`); both may be empty |

A pack file adds `name`, `description`, `detect: {adapter: duckdb, extensions: [...]}` and `aliases`: name prefixes the functions are also registered under, and what they stand for (`{anofox_fcst_: ""}`, `{anofox_optimize_: opt_}`). New packs go in [src/packs/](../src/packs/) and the list in [src/parser/packs.rs](../src/parser/packs.rs).
