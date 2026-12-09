# Lint

`dbt-lineage lint` checks the lineage graph and schema YAML without running dbt. The same findings appear in the CI report (`ci report`), as inline annotations (`ci annotations`) and as editor diagnostics (`dbt-lineage lsp`).

```bash
dbt-lineage lint                                   # default rules
dbt-lineage lint --enable source-outside-staging   # plus an opt-in rule
dbt-lineage lint --enable all --disable root-model # everything but one
dbt-lineage lint -o sarif                          # also json, codeclimate
```

It exits 1 when there is an error-severity finding. Findings on models from installed packages (`dbt_packages/`) are left out.

## Rules

On by default:

| Rule | Severity | Finds |
| --- | --- | --- |
| `undefined-source` | error | a `ref()`/`source()` to nothing defined |
| `circular-ref` | error | a cycle in the lineage graph |
| `private-ref` | error | a ref to an `access: private` model from outside its `group` (dbt rejects these) |
| `unused-source` | warning | a source table no model reads |
| `model-without-source` | warning | a model whose upstream is all unresolved |
| `hidden-dependency` | warning | a model that names a model, seed, snapshot or source without `ref()`/`source()` (see below) |
| `deprecated-ref` | warning / info | a ref to a model (or model version) past its `deprecation_date`; info while the date is still ahead |
| `dead-end-model` | info | a model nothing depends on (no model, test or exposure) |
| `missing-description` | info | a model or source without a description |

Opt-in modeling rules, in the spirit of [dbt-project-evaluator](https://github.com/dbt-labs/dbt-project-evaluator):

| Rule | Severity | Finds |
| --- | --- | --- |
| `source-outside-staging` | warning | an intermediate or mart model reading a source directly |
| `staging-on-staging` | warning | a staging model reading another staging model |
| `source-and-model-join` | warning | a model reading both a source and a model |
| `root-model` | warning | a model with no `ref()` or `source()` (usually a hard-coded table name) |
| `public-model-without-contract` | warning | an `access: public` model without `contract: {enforced: true}` |
| `rejoined-upstream` | info | a model used only by one child that also reads the model's parent: B in A → B → C with A → C |
| `model-fanout` | info | a model with more than `max_fanout` (default 3) direct child models |
| `naming-convention` | info | a model in a layer folder without the layer's prefix (`staging/` → `stg_`, `intermediate/` → `int_`) |

### `hidden-dependency`

dbt orders a build by `ref()` and `source()`. A model that reads a table by its name is invisible to that order: dbt may build it before its input, and `state:modified+` won't rebuild it after the input changes. This is how DuckDB extensions take their input, as a string or an identifier:

```sql
-- Hidden: dbt doesn't know demand_forecast reads weekly_sales.
select * from ts_forecast_by('weekly_sales', material, week, qty, 'AutoETS', 13, '1w', MAP{})

-- Either render the ref into the string ...
select * from ts_forecast_by('{{ ref("weekly_sales") }}', material, week, qty, 'AutoETS', 13, '1w', MAP{})

-- ... or declare it in a comment, which dbt also reads.
-- depends_on: {{ ref('weekly_sales') }}
select * from ts_forecast_by('weekly_sales', material, week, qty, 'AutoETS', 13, '1w', MAP{})
```

The rule reports a string argument of any table function (`from f('orders')`) that names a model, seed, snapshot or source table, an identifier in the input position of a [known table function](TABLE_FUNCTIONS.md) (`ts_stats_by(orders, ...)`), and a hard-coded table in `from`/`join` (`from main.orders`), when the model has no `ref()`/`source()` to it. CTE names are not relations. Tables a function reads without being told (`cold_start_analogs` reading `bom_items`) are checked once the function declares them with `reads` in `dbt-lineage.yml` ([TABLE_FUNCTIONS.md](TABLE_FUNCTIONS.md#tables-a-function-reads-by-convention)); until then, list them with `-- depends_on:`.

Layers come from the folder (`staging`, `intermediate`, `marts`) or, failing that, the name prefix (`stg_`, `int_`, `fct_`/`dim_`). Models in no recognisable layer are not checked by the layer rules.

## Config file

`dbt-lineage.yml` (or `.yaml`) next to `dbt_project.yml` is read by `lint`, `ci report`, `ci annotations` and the language server:

```yaml
lint:
  disable: [dead-end-model]
  enable: [source-outside-staging, staging-on-staging, model-fanout]
  max_fanout: 5
  layer_prefixes: {staging: stg_, intermediate: int_, marts: fct_}
ci:
  hide_sections: [gaps]
  changed_model_checks: [description, tests]   # default: description, tests, primary-key, contract
```

Command-line flags apply on top: `--enable`/`--disable` (`--lint-enable`/`--lint-disable` on `ci report` and `ci annotations`) after the file's lists, and `--hide-sections` in addition to the file's. Unknown keys and rule names are errors, so a typo doesn't silently do nothing. `layer_prefixes` replaces the default map.

## Ignoring one node

To exempt a single model or source table, list the rules under `meta.dbt_lineage.ignore` in its YAML (`config.meta` works too):

```yaml
models:
  - name: finance_export          # read by a tool outside dbt
    meta:
      dbt_lineage:
        ignore: [dead-end-model]

sources:
  - name: legacy
    meta: {dbt_lineage: {ignore: [unused-source]}}   # every table of the source
    tables:
      - name: accounts
```
