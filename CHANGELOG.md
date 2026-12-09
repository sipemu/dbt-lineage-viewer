# Changelog

Notable changes per release. Full per-release notes live on the
[GitHub Releases page](https://github.com/sipemu/dbt-lineage-viewer/releases).

## [Unreleased]

## [0.23.0] – 2026-12-09

### Changed

- Table-function definitions come in packs (`src/packs/anofox_*.yml`,
  `src/packs/duckdb.yml`) that apply only to projects using them: detected
  from the dbt profile (a DuckDB target loading the extensions) or hooks, or
  listed in `dbt-lineage.yml` (`table_functions: {packs: [...]}`, `[]` for
  none). Other projects no longer read `iqr(...)` or `volume(...)` the
  anofox way (#91). See `docs/TABLE_FUNCTIONS.md`.
- The DuckDB-extension fixture builds a model for every pack function, so CI
  checks each one's output columns against the extensions' current community
  builds (#85), on DuckDB 1.5.6, the oldest version they support. dbt v2's
  DuckDB driver is 1.5.4 (dbt 2.0.14 to 2.0.17), so the fixture is built with
  the DuckDB CLI and dbt only parses it. The check runs in its own workflow,
  only when packs or table-function code change, and weekly.
- `diff_joindiff`'s output ends with `changed_columns` (current
  anofox_tabular).
- Column lineage reads `(values ...) t(a, b)`: subquery column aliases
  rename its columns, and `VALUES` rows give columns (they were none).
- `lint --no-cache` no longer writes the parse cache.

### Added

- MCP tools for writing and checking models (#89), reading the project from
  disk on every call so an agent sees its own edits: `check_model` (a model's
  columns and the upstream columns each reads, refs to nothing, tables read
  without `ref()` and lineage gaps; with `sql`, for a draft before it is
  written), `lint`, `lineage_gaps` and `table_functions`. New prompt
  `build-model` walks the loop: draft, `check_model`, fix, write, `lint`,
  then `dbt build`.
- Packs for anofox_similarity (similar materials, cold-start analogs,
  predecessors, BOM conversion and explosion, SAP materials),
  anofox_optimize (the `opt_*_by` and `*_objectives_by` macros) and
  anofox_scenario (#86). One pack per extension, applied only where the
  profile loads it (`anofox_forecast`, `anofox_statistics`, …).
- Pack format: arguments by name (`{arg: group_col}`), named table
  arguments with default tables (`defaults: {bom_table: bom_items}`: a call
  leaving one out reads it by convention, which `hidden-dependency`
  checks), call forms with other output (`when: [materials_table]`), fixed
  input columns (`column: header_table.parent_material_id`) and alias
  prefixes that map to another (`{anofox_optimize_: opt_}`).
- Table functions can declare tables they read by convention (`reads:
  [bom_items]`, in a pack or `dbt-lineage.yml`), with `output` optional:
  `hidden-dependency` reports a model calling such a function without a
  `ref()` to them (#87).
- A known table function whose input table is computed at run time
  (`ts_forecast_by(getvariable('t'), ...)`) makes the model a lineage gap,
  *input table computed at run time* (#88).
- `dbt-lineage.yml` can declare a project's own table functions
  (`table_functions: {functions: [...]}`), in the format packs use.

## [0.22.0] – 2026-12-09

### Added

- Lint rule `hidden-dependency` (on by default, warning): a model that names
  a model, seed, snapshot or source without `ref()`/`source()`, so dbt may
  build it before its input. Catches the way DuckDB extensions take a table
  (`ts_forecast_by('weekly_sales', ...)`, `ts_stats_by(weekly_sales, ...)`)
  when the `-- depends_on:` comment is missing, and hard-coded tables in
  `from`.
- Column lineage through table functions: the anofox DuckDB extensions'
  (`ts_forecast_by`, `ts_fill_gaps_by`, `ts_stats_by`, `*_fit_predict_by`,
  `null_rate`, … about 50, with their `anofox_fcst_`/`anofox_tab_` aliases)
  and DuckDB's `query_table`, with the input named by a string, a ref
  rendered into the string, an identifier or a CTE.
- The PR comment's *Lineage may be incomplete* section lists models reading
  a table function dbt-lineage doesn't know.
- `scripts/accuracy-duckdb-ext/run.sh`: builds a fixture pipeline with the
  community builds of the extensions in CI, without Python, and fails when
  their output columns or dbt v2's lineage (`dbt parse`) disagree with
  dbt-lineage.

### Fixed

- Column lineage labels a column computed in a CTE or subquery `derived`
  downstream, where it said `aliased` or `direct` (`with c as (select
  count(id) as n ...) select n from c`). The edges are unchanged.

## [0.21.0] – 2026-12-06

### Changed (breaking)

- `-s`/`--select` follows dbt's selection syntax (#75). **A comma now means
  intersection, as in dbt** (it used to mean union): write `-s "a b"` for
  either. Also new: graph operators (`+m`, `m+`, `2+m`, `m+1`, `@m`),
  methods `fqn` (the default: a name or a `project.folder` prefix), `file`,
  `package`, `config.materialized`, `source`, `resource_type`, `exposure`,
  `metric`, `access`, `group`, and `*`/`?` wildcards. `path:` now matches
  whole folders (`models/stag` no longer matches `models/staging`). `-s`
  can be repeated, and `--exclude` takes the same syntax. The MCP
  `search_models` tool uses the same syntax.

### Added

- `dbt-lineage.yml` next to `dbt_project.yml` configures lint (`disable`,
  `enable`, `max_fanout`, `layer_prefixes`) and the CI report
  (`hide_sections`) for `lint`, `ci report`, `ci annotations` and the
  language server; command-line flags apply on top. Unknown keys and rule
  names are errors (#77).
- Per-node lint ignores: `meta: {dbt_lineage: {ignore: [rule, …]}}` on a
  model, source or source table (`config.meta` too) (#76).
- Opt-in modeling rules: `source-outside-staging`, `staging-on-staging`,
  `source-and-model-join`, `rejoined-upstream`, `model-fanout`,
  `root-model`, `naming-convention`, `public-model-without-contract`.
  Turn them on with `lint --enable` (`all` for every rule), `ci report
  --lint-enable` or the config file (#78).
- `deprecated-ref` (on by default): a warning for refs to a model or model
  version past its `deprecation_date`, info while the date is ahead (#79).
- [`docs/LINT.md`](docs/LINT.md): every rule, the config file and ignores.
- PR-scoped lint: with a base ref, `ci report` lints base and head and shows
  the findings the PR introduces first, then fixed and existing ones
  (collapsed). `--fail-on new-lint-errors` fails only on new errors (#73).
- **Changed models** report section: each added or modified model is
  checked for a description, tests, a key test and, when public, a
  contract. `--fail-on changed-models`; choose checks with
  `ci.changed_model_checks` (#74).

- dbt unit tests (`unit_tests:`): `coverage` counts them per model, they
  satisfy the changed-models `tests` check, and the **Changed models**
  section lists unit tests on a changed model or reading one through
  `given`, since their fixtures may need updating (#79).
- Saved queries (`saved_queries` in `manifest.json`) are lineage nodes
  downstream of their metrics, selectable with `saved_query:` (#79).

### Fixed

- `coverage` counts dbt 1.8+ `data_tests:` and model-level tests.
- Bitbucket Pipe: `FAIL_ON` accepts comma-separated lists and
  `verify-missed`.

## [0.20.0] – 2026-12-05

### Added

- `ci report --lint-disable <rules>` and `ci annotations --lint-disable
  <rules>` turn lint rules off (same names as `lint --disable`, which now
  also takes a comma-separated list). Action input `lint-disable`, GitLab
  input `lint-disable`, Bitbucket `LINT_DISABLE`, Azure `lintDisable`; the
  action applies it to the lint SARIF too (#71).
- `ci report --hide-sections <sections>` leaves sections out of the Markdown
  (`breaking-changes`, `changes`, `column-impact`, `gaps`, `verify`,
  `impact`, `plan`, `manifest`, `lint`, `summary`); hidden sections still
  count for `--fail-on`. Action/GitLab input `hide-sections`, Bitbucket
  `HIDE_SECTIONS`, Azure `hideSections` (#71).

### Changed

- The **Lineage may be incomplete** table is collapsed in a `<details>`
  block under its model count (#71).

### Fixed

- GitHub Action: the lint SARIF upload was empty when `verify` or
  `base-manifest` was set, because those flags were passed to `lint`.

## [0.19.0] – 2026-11-07

### Added

- GitLab CI/CD Catalog: `integrations/gitlab` is laid out as the catalog
  project (typed `spec:inputs`, README, a test dbt project) with a
  `.gitlab-ci.yml` that runs the component from the commit, checks its
  report, dotenv and Code Quality output, and releases semantic-version tags
  to the catalog with the `release` keyword. The README lists the manual
  publishing steps. `scripts/check-gitlab-component.py` validates the
  component against GitLab's CI schema in GitHub CI (#62).
- GitLab Code Quality report (`ci annotations --format codeclimate`, `lint
  -o codeclimate`): `type` and `categories` per finding, fingerprints unique
  when a node repeats a rule (and still independent of message wording),
  and paths relative to the repository root even when git cannot read the
  checkout, using `CI_PROJECT_DIR` (or the GitHub, Bitbucket, Azure
  equivalent). The component now writes it with `ci annotations` (#62).
- Bitbucket Pipe brought up to Atlassian's pipe requirements: `pipe.yml`
  pins the image version and declares every variable with its default,
  the README follows the required sections (YAML Definition, Variables,
  Details, Prerequisites, Examples, Support), `pipe.sh` validates its
  variables and logs through a toolkit-style `common.sh` (`DEBUG: 'true'`
  traces it), and there is a complete `bitbucket-pipelines.yml` example.
  The publishing steps for a Bitbucket mirror and the Pipes directory are
  in `integrations/bitbucket/README.md`. An end-to-end test runs the pipe
  image on a fixture repository against a mocked Bitbucket API and
  Pipelines proxy (`integrations/bitbucket/test`, in CI and via
  `cargo test --release --test bitbucket_pipe_test -- --ignored`).
- `ci annotations --report-id` names the Code Insights report (default
  `dbt-lineage`), for repositories with several dbt projects. The pipe's
  `REPORT_ID` variable sets it.
- `BITBUCKET_API_URL` overrides the Bitbucket API base URL for `ci comment`
  and `ci annotations --post`.

- Column lineage from SQL alone renders more of what `dbt compile` would:
  macro parameter defaults that read earlier parameters
  (`alias=column_dict[key]['alias']`, Fivetran's `coalesce_rename`), models
  that read a relation named by a var (`from {{ var('accounts') }}`) or pick
  their SQL with `{% if %}`, lists built by `{% set x = a + b %}` that are
  then `.append()`ed, `var()` resolved for the package of the model being
  rendered (not the macro asking), dbt's macros called without `dbt.`, and
  `dbt_utils.get_single_value()` / `run_query()` columns as an empty result
  (their defaults apply; no data is assumed). dbt_salesforce goes from 661 to
  719 of 719 column dependencies (precision 76% to 100%), dbt_quickbooks
  2,055 to 2,587 (99% to 100%), dbt_netsuite 1,118 to 1,318 (97.8% to
  97.5%: YAML declares source columns the test data lacks), dbt_jira 713 to
  805, dbt_hubspot 2,146 to 2,225, dbt_shopify 5,109 to 5,192, dbt_stripe
  1,576 to 1,588, dbt_zendesk 1,553 to 1,563 and tuva 10,359 to 10,451
  (precision 99.0% to 99.6%).
- `ci report` lineage gaps name models whose columns depend on warehouse
  data (`dbt_utils.get_column_values()`, `run_query()`,
  `get_single_value()`, `get_query_results_as_dict()`), e.g. pivots with a
  column per value, which no offline reading can know.
- Column lineage renders model Jinja when it writes the SELECT (loops,
  macros producing columns or whole queries), approximating `dbt compile`
  without dbt: the project's and installed packages' macros with their
  namespaces and `adapter.dispatch`, `vars`, and the columns already known
  for each upstream relation answering `adapter.get_columns_in_relation`.
  From SQL alone, Fivetran's dbt_hubspot goes from 46% to 92% of column
  dependencies (precision 92% to 97%), dbt_jira 39% to 73%, dbt_shopify 52%
  to 94%, dbt_quickbooks 44% to 69%, dbt_netsuite 25% to 61%, dbt_zendesk
  24% to 93%, dbt_stripe 34% to 87%, dbt_salesforce 74% to 92% and tuva 51%
  to 73%, with precision up on every project (tuva 93% to 98%, salesforce
  48% to 76%). Tuva with compiled SQL also rises from 9,664 to 10,090 of
  12,143, as models missing from the manifest are now rendered. Models that read warehouse data at render time
  (`run_query`, `get_column_values` pivots) or introspect relations with
  unknown columns fall back to the previous Jinja handling. Uses the
  `minijinja` crate.

- `plan` / `diff` / `ci report` mark nodes modified the way dbt's
  `state:modified` does for changes outside the node's own file: an edited
  macro the node calls (directly or through other macros), edited YAML
  properties (config, contracts; descriptions and columns only with
  `persist_docs`), edited `dbt_project.yml` configs for its directory, and
  changed `vars` it reads. A modified source selects its downstream
  (`source:<name>+`).
- `plan` closes more gaps with `state:modified`: with `persist_docs`, an
  edited `{% docs %}` block marks the models whose model or column
  descriptions reference it via `doc()`. A package re-pinned in
  `packages.yml` / `package-lock.yml` (version, revision or source) marks
  every model and macro calling into it (`pkg.macro(…)` or a dispatch into
  its namespace), since its macro bodies can't be compared without
  installing both versions; new and re-pinned packages are selected as
  `package:<name>+`. Changes dbt ignores (descriptions without
  `persist_docs`, documented columns of a source or model) no longer
  trigger a rebuild on their own.
- Rebuild-selector benchmark (`scripts/accuracy-plan/`): replays 12 real
  commits per pinned project and compares `plan`'s selection with
  `dbt ls -s state:modified+`. Column-impact benchmark
  (`scripts/accuracy-impact/`): removes columns one at a time and compares
  the PR comment's column impact with sqlglot lineage. Both run weekly in
  the accuracy workflow with a baseline gate.

- Column lineage reads `target/catalog.json` (from `dbt docs generate`) when
  present: the warehouse's actual columns, so `select *` from a source
  expands to columns YAML doesn't declare. With compiled SQL and the catalog,
  Fivetran's dbt_hubspot reaches 100% of column dependencies at 100%
  precision and dbt_jira 100% at 99%.

- `exposures anofox` maps dashboards that read files to dbt models (#66):
  `read_parquet` / `read_csv` / `read_json` with a literal path, or a `||`
  concatenation ending in one (`getvariable('anofox_data') ||
  '/package_downloads.parquet'`), depends on the model, seed, snapshot or
  source named like the file. Tables and views a scanned file creates
  (`CREATE TEMP TABLE t AS FROM read_parquet(…)`) now stand for what they
  read, so panels reading `t` depend on those. Unmatched file reads are
  reported on stderr; `--file-pattern '{model}.parquet'` sets how files are
  named.
- `ref()` / `source()` arguments may concatenate string literals with loop
  variables or macro parameters (`ref('int_' ~ m ~ '_double_entry')`, `~` or
  `+`), and a for-loop in a macro over a parameter whose default is a literal
  list is expanded over that default. Fivetran's dbt_quickbooks
  (`get_enabled_unioned_models`) goes from 200 to 210 of 210 model
  dependencies; every pinned project in the model-accuracy corpus is now at
  100%.
- Column lineage traces scalar subqueries in a projection:
  `(select name from measures where id = 'X') as measure_name` reads
  `measures.name`.
- `scripts/accuracy-columns/run.py --reuse` re-measures from an earlier run's
  dbt artifacts without re-running dbt, and `--dump DIR` writes the reference
  and dbt-lineage edges for `compare.py -v`. A project's `columns` entry may
  set its own `lineage_dir`.

### Changed

- The regex column analyzer now only fills in models the AST analyzer can't
  parse; it used to add its guesses to every model. Edges with an empty
  column name are dropped. Column-lineage precision from SQL alone on the
  Fivetran packages: 83% → 87% (hubspot), 92% → 93% (jira); with compiled SQL
  96–98% → 99–100%.

- Lineage continues into installed packages: models, seeds, snapshots and
  sources under `dbt_packages/` are part of the graph (a project model
  shadows a package model of the same name), so refs to package models are
  no longer phantom nodes. Lint and summary leave package nodes out; the PR
  diff stays project-only (the base checkout has no installed packages).
- Inline conditionals between literals count both branches:
  `ref('a' if x else 'b')`, and `{% set t = 'a' if x else 'b' %}` passed to a
  macro; a variable set to a literal is substituted into later expressions.
- The accuracy check covers six more Fivetran packages (shopify, quickbooks,
  netsuite, zendesk, stripe, salesforce) and tuva's column lineage, with
  per-project known misses in `scripts/accuracy/baseline.json`; only
  quickbooks' refs built by string concatenation in a macro loop remain.
- Large-project benchmark (`scripts/bench-scale/`, BENCHMARKS.md): projects
  of 2k–20k models built from the real corpus; every operation scales
  linearly; a weekly CI step fails on super-linear growth.
- Cross-project refs: `ref('project', 'model')` resolves within the root
  project or an installed package; to any other project (dbt Mesh, not
  installed) it becomes an external node `project.model`, so it no longer
  merges with a local model of the same name.
- `var()` resolution for dependencies: `{{ var('x') }}` whose value is Jinja
  (`"{{ ref('orders') }}"`, tuva's style) and `ref(var('model_name'))`, from
  the project's and the installed packages' `vars`.

### Fixed

- Column lineage from SQL alone, `vars` in packages: a package's own
  `dbt_project.yml` vars scoped to itself (`vars: {jira: {issue: …}}`, as
  Fivetran packages declare their sources) now apply to its models when it is
  installed in `dbt_packages/`, under the root project's vars (global or
  `vars: {jira: {…}}`), which win as in dbt. Blocks a package scopes to
  another package no longer leak into the flat var map used for refs.
- Column lineage from SQL alone, rendering: `graph.nodes` and
  `graph.sources` hold the parsed project's models, seeds, snapshots and
  sources (dbt-style unique ids, `resource_type`, `name`, `package_name`,
  `config.materialized` / `tags`, YAML-declared `columns`,
  `depends_on.nodes`), so macros that look nodes up render instead of
  stopping on `raise_compiler_error` (tuva's `data_quality__logical_*`).
  `return()` ends the macro as in dbt; `adapter.get_relation()` is `none` for
  an unknown table and finds known sources and models by identifier;
  `dict.get()` of a missing key is `none`.
- Column-accuracy check: Fivetran packages are measured from their
  `integration_tests` project, where dbt ran, so its `vars` (jira's
  `issue_field_history_columns`) shape the rendered SQL as they did the
  reference. dbt_jira from SQL alone: 805 → 930 of 971 edges (82.9% →
  95.8%), precision 98.4% → 98.6%; dbt_hubspot 2,225 → 2,226.
- Bitbucket Pipe: Code Insights without a token now goes through the
  Pipelines proxy at `host.docker.internal:29418`. Pipes run in their own
  container, so `localhost:29418` did not reach it there. Git proxy settings
  that point at `localhost:29418` are redirected the same way when the PR
  destination branch is fetched.
- Code Insights bodies follow Bitbucket's schema more closely. The report
  carries `external_id`, and its details mention when findings beyond the
  1,000-annotation limit were left out. Annotations carry `result` and
  `link`, `details` is capped at 2,000 characters, and paths are normalised
  to be relative to the repository root. An annotation without a usable path
  goes to the report overview instead of pointing at an invalid file. At
  most 1,000 annotations are ever sent per report. A token now takes
  precedence over `BITBUCKET_PROXY`.

- Manifest mode counted `on-run-start` / `on-run-end` hooks (resource type
  `operation`) as models, so `summary` counted them and `lint`
  flagged them as dead-end models (#69).

- Compiled SQL from `target/manifest.json` is now used for package models:
  dbt records their `original_file_path` relative to the package, so the
  checksum check looked for the file in the wrong place and fell back to
  parsing the Jinja SQL. Tuva's column lineage with compiled SQL: 9,664 →
  12,141 of 12,143 dependencies (80% → 99.98%), measured from its
  `integration_tests` project where dbt ran.
- Column lineage used ~100 MiB per worker thread on large projects
  (2.1 GB at 2.2k models): the regex fallback's case-insensitive Unicode
  patterns. Now 318 MiB and faster, with identical output.
- Refs inside SQL comments and string literals were ignored, but dbt
  renders that Jinja: `-- depends_on: {{ ref('x') }}` (dbt's documented way
  to force a dependency) and `'{{ ref("x") }}'` both make `x` a parent. Only
  `{# #}` comments are now excluded, as in dbt (checked with `dbt parse`).
- Versioned models (dbt 1.5+) were broken in every mode: manifest ids
  `model.proj.dim.v2` collapsed to `model.v2`, SQL-parse mode treated
  `dim_v1.sql` / `dim_v2.sql` as unrelated models so `ref('dim')` became a
  phantom node, and `ref('dim', v=1)` dropped the version. Versions now
  follow dbt: nodes `model.dim.v2` labelled `dim.v2`, files `<name>_v<v>` or
  `defined_in`, unversioned refs to `latest_version` (default: highest).
  Tested against `dbt parse` on a fixture project.
- Column-accuracy measurement: Fivetran's seeds landed in `main` while its
  sources read `<pkg>_integration_tests`, so staging models compiled to
  `null` placeholders for the reference and every tool. The README numbers
  are now measured over real source tables.

## [0.18.0] – 2026-11-06

### Added

- Column lineage reads dbt-compiled SQL from `target/manifest.json` (after
  `dbt compile` / `dbt run`) for every model whose file still matches the
  checksum dbt recorded; relation names and inlined ephemeral models map back
  to graph nodes. Measured against sqlglot, Fivetran's dbt_jira goes from 22%
  to 100% of column dependencies and dbt_hubspot from 15% to 100%.
- `ci report --base-manifest` (Action: `base-manifest`): the base branch's
  compiled manifest, so PR column impact uses compiled SQL on both sides.
  Per model, both sides use the same method (compiled only when both have it
  for that model), so an edited file never shows spurious removed columns.
- `verify --no-cache`, for measuring a parser you're changing (the parse
  cache only invalidates per release).
- The accuracy workflow also measures column lineage against sqlglot
  (`scripts/accuracy-columns/run.py`: `dbt seed` + `dbt run` on DuckDB, raw
  and compiled) and fails when recall or precision drops below
  `baseline.json`.

### Fixed

- Debug builds overflowed Windows' 1 MiB main-thread stack on every
  command; the CLI now runs on a thread with an 8 MiB stack.

## [0.17.0] – 2026-11-06

### Added

- `ci report --verify` (GitHub Action: `verify: true`) compares the parsed
  lineage with `manifest.json` from a `dbt parse` step and adds a **Lineage
  verified against dbt** section to the PR comment; `--fail-on verify-missed`
  fails the check when parsing missed a dependency.
- The PR comment lists models on the impact path whose lineage may be
  incomplete (**Lineage may be incomplete**): `ref()` / `source()` calls with
  computed arguments, and SELECTs written by a Jinja loop or macro.
- CI accuracy check (`scripts/accuracy/`, `.github/workflows/accuracy.yml`):
  runs `verify` on five public projects pinned to commits, on parser changes
  and weekly, and fails on any missed dependency.
- README: column-lineage accuracy, measured against sqlglot over dbt-compiled
  SQL (`scripts/accuracy-columns/`).

### Changed

- **Upgrade recommended:** column impact in the PR comment was nearly always
  empty on real projects before this release.
- Column lineage rewritten as a scope-based analyzer. It traces columns
  through CTEs, subqueries, joins, unions and `select *` (expanded by name in
  dependency order), and neutralises Jinja instead of giving up on it.
  Measured against sqlglot: jaffle-shop 0% → 100% of column dependencies
  (100% precision); in Fivetran's dbt_jira and dbt_hubspot every plain-SQL
  model is complete (overall 0.7% → 22% and 1% → 15%; the rest is SQL
  generated by Jinja).
- Source nodes carry their YAML-declared columns, seeds their CSV header,
  and models without readable SELECT columns their YAML-declared ones.

### Fixed

- Column impact never reported removed columns of models ending in
  `select * from <cte>` (the dbt-recommended staging style): removals are now
  detected on the analyzer's inferred output columns.
- `verify` reported dbt `analyses/` as models that parsing missed and exited
  1 on any project with analyses.

## [0.16.0] – 2026-11-06

### Added

- `dbt-lineage verify` compares SQL-parse lineage with a `manifest.json`
  from `dbt parse`: dependencies dbt has that parsing missed, dependencies
  parsing found that dbt doesn't record, and models only one side knows. Text
  or JSON (with recall/precision); exits 1 when a dependency was missed.
- README: an Accuracy section with `verify` results on five public dbt
  projects, and a comparison with dbt v2 / the dbt VS Code extension / dbt
  platform Advanced CI.
- VS Code extension 0.2.0 (`editors/vscode`): **Show impact of my changes**
  runs `ci report` against the base branch and renders it in a panel (tables,
  offline Mermaid impact graph, status-bar item, optional refresh on save).
  Platform packages bundle the checksum-verified release binary, so the
  extension needs no separate install; a universal package falls back to
  `dbt-lineage` on `PATH`. The publish workflow builds and publishes all
  targets to the VS Code Marketplace and Open VSX.

### Changed

- **Upgrade recommended:** earlier versions under-reported downstream impact
  on Jinja- and macro-heavy projects.
- SQL-parse lineage now finds 100% of dbt's dependencies on the five
  projects in the README, up from 78% overall (tuva 91%, cal-itp 73%,
  dbt_hubspot 56%, dbt_jira 83%):
  - `ref()` / `source()` count anywhere inside `{{ }}` / `{% %}`, not only as
    the whole expression: `{% set x = ref('a') %}`,
    `dbt_utils.star(from=ref('a'))`, `union_relations([ref('a'), ...])`, and
    versioned `ref('m', v=2)`.
  - Macros that reference models are followed, with fixed refs in the body
    or refs built from literal arguments (positional, keyword or default).
    Macros come from the project's `macro-paths` and from installed packages
    in `dbt_packages/`; a macro dispatching through `adapter.dispatch`
    inherits its `default__` implementation (Fivetran's `union_connections`).
  - Loops over literal lists, including lists built with `set` and
    `.append()`, yield one ref/source per item.

### Fixed

- The lexer ended a Jinja block at a `}}` or `%}` inside a string in it
  (`post_hook="{{ grant() }}"`), and the leftover quote then hid every ref
  after it in the file.
- The parse cache didn't notice edited macros or a new dbt-lineage version, so
  results could stay stale until `--no-cache`. Both are now part of the cache
  key.

## [0.15.0] – 2026-11-05

### Added

- `dbt-lineage exposures superset --exports <zips|dirs>` — offline Apache
  Superset importer: dashboard exports (ZIP or unpacked) → charts in the
  dashboard layout → datasets → tables (`schema.table_name`, or the tables a
  virtual dataset's SQL reads, Jinja neutralised). `{name}` in `--url` is the
  slug (else the uuid); owner defaults to `superset`. The legacy JSON export
  is read too. Tested on Superset's bundled example dashboards; output passes
  `dbt parse` (#54).
- `dbt-lineage exposures powerbi --reports <files|dirs>` — offline Power BI
  importer: PBIP projects (`*.Report/definition.pbir` → `*.SemanticModel`,
  TMDL or `model.bim`) and `.pbit` templates (UTF-16 `DataModelSchema`), one
  exposure per report. Tables come from partition sources: Power Query
  navigation steps (`{[Schema=…,Item=…]}`, nested `{[Name=…,Kind="Table"]}`
  for Snowflake/Databricks/BigQuery), native SQL (`Value.NativeQuery`,
  `[Query="…"]`), shared expressions referenced by name, Direct Lake entities.
  `.pbix` files and reports on published semantic models are skipped with a
  note. Tested on 13 public repositories; output passes `dbt parse` (#54).

## [0.14.0] – 2026-11-05

### Added

- `dbt-lineage ci annotations --format sarif|codeclimate|bitbucket|azure` —
  lint findings as inline annotations. `bitbucket --post` publishes a Code
  Insights report (`PASSED`/`FAILED`) with up to 1,000 annotations in batches
  of 100, authenticated by token or through the Pipelines proxy
  (`localhost:29418`); `azure` prints `##vso[task.logissue]` commands (#63, #64).
- The Bitbucket Pipe publishes the Code Insights report by default
  (`INSIGHTS: "false"` to skip).
- Azure Pipelines step template `integrations/azure/dbt-lineage.yml`: report,
  build issues, sticky PR comment via `System.AccessToken`, report artifact.
  Not yet tested on Azure DevOps (#64).
- `dbt-lineage exposures tableau --workbooks <files|dirs>` — reads Tableau
  workbooks offline (`.twb`, `.twbx`): one exposure per dashboard, with the
  tables of the datasources behind its worksheets (table relations, joins,
  federated connections, custom SQL). Extracts, file sources and published
  Server datasources are skipped with a note. Tested on 15 public workbooks;
  output passes `dbt parse` (#54).
- `dbt-lineage exposures looker --lookml <dirs|files>` — offline Looker
  importer: LookML dashboards (`.dashboard.lookml`) → the explores their
  elements query → base and joined views → tables (`sql_table_name`, or the
  tables a `derived_table` SQL reads, following `${view.SQL_TABLE_NAME}`,
  `extends:` and refinements). No Looker API access needed. Tested on four
  public LookML blocks; output passes `dbt parse` (#54).

### Fixed

- **`check-manifest` reported every real dbt project as stale.** It used the
  manifest's `path` (relative to the resource folder, virtual for generic
  tests) instead of `original_file_path`, ignored disabled nodes, and compared
  plain SHA-256 where dbt hashes stripped (seeds, older dbt) or
  whitespace-collapsed (SQL, dbt 1.10+) contents. Verified on tuva with a
  manifest from `dbt parse`: in sync, and a one-line edit is detected.
- MCP `summary` tool and resource reported `project_name: null`; they now read
  it from `dbt_project.yml`.

## [0.13.0] – 2026-11-05

### Added

- `dbt-lineage exposures anofox --dashboards <files|dirs>` — imports
  [anofox-visualization](https://github.com/DataZooDE/anofox-visualization)
  dashboards (DuckDB `.sql` files with `::ROLE` panels) as dbt exposures:
  title, description and owner from `-- @` headers, dependencies from the
  tables read outside CTEs, table functions and tables the scripts create
  themselves; `--url` template with `{name}`. Validated with `dbt parse` on
  the anofox-visualization examples (#54).

## [0.12.1] – 2026-11-04

### Fixed

- `site`: lineage diagrams wider than the page were clipped at the frame's
  edge (scrollable, but with no visible hint). They now shrink to fit, down to
  60% of natural size, and only scroll beyond that.
- `lsp`: hover shows file paths with forward slashes on Windows.

## [0.12.0] – 2026-11-04

### Added

- **Breaking-change detection for governed models** (#51): `diff`, `ci report`
  and the PR comment flag removed or retyped contract columns, dropped
  contracts, narrowed `access`, and removed versions or governed models;
  `ci report --fail-on breaking-changes`. New lint rule `private-ref` for refs
  to `access: private` models from outside their group.

- `dbt-lineage site` — static lineage site for GitHub/GitLab Pages: searchable
  index, one page per node with a linked lineage diagram, upstream/downstream,
  tests, columns with column-level lineage, and highlighted SQL; light/dark and
  phone-friendly, no server or CDN (#52). See `docs/SITE.md`.
- AutomateDV / dbtvault-style models: dependencies passed as `source_model`
  (a `set` variable, a literal argument, or a YAML metadata block) become
  lineage edges. Previously every Data Vault model looked like an orphan.
- `dbt-lineage exposures metabase --url … [--write models/exposures_metabase.yml]`
  — imports Metabase dashboards as dbt exposures: tables read by native SQL
  and GUI questions (legacy MBQL and staged pMBQL, joins, nested questions)
  are mapped onto models and sources; unmatched tables are reported. See
  `docs/BI.md` (#54).

### Changed

- Column lineage is ~30× faster on large projects: the regex analyzer reuses
  compiled per-column patterns and both analyzers run in parallel (8.7 s →
  0.3 s for 1,500 models). Results are unchanged.
- CI workflows moved to Node 24 action versions (checkout v5, artifact
  v6/v7, docker v4/v7, action-gh-release v3, codecov v6).

### Fixed

- Schema YAML robustness, found on real projects (tuva): `<<: *anchor` merge
  keys are applied, `tags: foo` is accepted as well as a list, and files with
  duplicate keys load PyYAML-style (last value wins) instead of being dropped.
  Each of these silently lost descriptions, materializations and tags for
  every model in the file, which showed up as phantom changes in `diff`.
- Column impact analyzed every model in the base tree; it now analyzes only
  models downstream of the changed ones (1,000-model project: 5.6 s → 66 ms
  for a renamed column).
- Parse cache version bumped so cached results from older versions are
  re-parsed.
- `lint --disable` help listed only four of the six rules; removed the unused
  `LintConfig::generic_only` flag (`generic-only` is a coverage finding).
- `dbt-lineage lsp` — stdio Language Server: hover and go-to-definition on
  `ref()` / `source()`, a code lens per model (upstream/downstream counts,
  impact severity), and `lint` findings as diagnostics refreshed on save.
  Projects are found per file via the nearest `dbt_project.yml` (feature
  `lsp`, on by default) (#53).
- VS Code extension in `editors/vscode` (language client plus a
  *Show lineage* webview), and Neovim / Helix setup in `docs/EDITORS.md`.

## [0.11.0] – 2026-11-04

### Added

- **Column-level impact.** `diff`, `ci report` and the PR comment list
  removed or renamed columns that downstream columns are still computed
  from (e.g. renaming `orders.total_amount` breaks `customers.lifetime_value`),
  using column lineage of the base tree. Modified models list added and
  removed column names instead of a count (#49).

### Changed

- GitHub Action posts its comment with `dbt-lineage ci comment` (no third-party
  comment action) and uses `upload-sarif@v4`.
- PyPI packaging as `dbt-lineage-cli` (publishing pending, #55).

### Fixed

- MCP server and TUI column lineage silently fell back to name matching when
  started outside the project directory (e.g. `claude mcp add … -p /abs/path`):
  model SQL was read relative to the current directory.
- Manifest mode used dbt's `path` (relative to the model folder) instead of
  `original_file_path`, so file reads (column lineage, SQL viewer, SARIF
  locations) pointed at non-existent files.

## [0.10.2] – 2026-11-04

### Fixed

- GitHub Action: SARIF upload was rejected ("multiple SARIF runs with the same
  category"); lint and coverage now upload under separate categories, so
  findings show inline on PRs.
- CI report suggests `dbt build -s` (the selection can include seeds and
  snapshots, which `dbt run` skips).

## [0.10.1] – 2026-11-04

### Fixed

- **GitHub Action failed at install** with exit code 23 when `version: latest`
  (the default): `curl | grep -m1` was killed by SIGPIPE under `pipefail`.
  The release lookup is now authenticated with the job token, avoiding the
  anonymous API rate limit on shared runners.

### Added

- `dbt-lineage ci comment --file report.md` — create or update one sticky
  PR/MR comment on GitHub, GitLab, Bitbucket or Azure DevOps (#43).
- GitLab CI/CD component in `integrations/gitlab` (report, sticky MR note,
  Code Quality, dotenv outputs) (#62).
- Bitbucket Pipe in `integrations/bitbucket`; image
  `ghcr.io/sipemu/dbt-lineage-pipe` published on release (#63).
- `dbt-lineage --version`.
- Homebrew: `brew install sipemu/tap/dbt-lineage` (#56).

## [0.10.0] – 2026-11-04

### Added

- `dbt-lineage ci report` — one Markdown report (diff, rebuild selector,
  manifest freshness, lint, project summary) for PR/MR comments, with
  `--fail-on lint-errors,plan-empty,manifest-stale|never` exit codes and
  `--outputs` for `$GITHUB_OUTPUT` / dotenv files. `--base auto` picks the
  target branch from GitHub, GitLab, Bitbucket or Azure DevOps env vars and
  resolves/fetches `origin/<branch>` in PR checkouts (#43).
- Release workflow moves a floating major tag (`v0`) after each release (#46).
- `ci report` includes a Mermaid diagram of the changed nodes and everything
  downstream of them, styled by status; GitHub, GitLab and Azure DevOps render
  it inline in the PR/MR comment (#50).
- `cargo binstall dbt-lineage` installs the pre-built release binary (#56).
- `.pre-commit-hooks.yaml` with `dbt-lineage-lint` and
  `dbt-lineage-check-manifest` hooks (#57).
- Container image `ghcr.io/sipemu/dbt-lineage` (Alpine + git, static musl
  binary, amd64/arm64), published by the release workflow (#58).
- `lint -o codeclimate` — GitLab Code Quality report for inline MR findings
  (part of #62).

### Changed

- GitHub Action is a thin wrapper around `ci report`: `fail-on` now honors
  `plan-empty` and `manifest-stale`, no longer needs `python3`, keeps error
  output out of the PR comment, quotes the manifest path, posts the report to
  the job summary, and defaults `base` to the PR target branch (#44).

### Fixed

- `diff` / `plan` against a git ref now build the base graph with the same
  pipeline as the working tree. Previously the base used a models-only parser,
  so every seed, test and exposure showed as "added" and every description as
  "changed".
- `diff` / `plan` detect SQL, Python and seed-file body changes. Previously a
  changed `SELECT` or `WHERE` was not "modified" unless materialization, tags,
  columns or description changed, so `plan` left it out of the rebuild set.
- **`plan` selected upstream instead of downstream.** It emitted `+model`,
  which in dbt selects the model's ancestors; it now emits `model+` (the model
  and its descendants), as documented. Sources, exposures, metrics and
  semantic models are no longer emitted, since dbt cannot build them.
- **SARIF findings never showed inline on PRs.** `lint -o sarif` emitted
  results without locations (GitHub drops those) and `coverage -o sarif`
  guessed `models/<name>.sql`, wrong for nested folders and projects in a
  subdirectory. Both now point at the node's real file, relative to the
  repository root; undefined refs point at the model that references them.
- `diff` / `plan` only use `target/manifest.json` when both sides have one; a
  locally compiled manifest no longer makes every node look removed + re-added.

## [0.9.1] – 2026-06-08

### Changed

- `action.yml` description trimmed to fit the GitHub Marketplace's
  125-character limit. No functional changes.

## [0.9.0] – 2026-06-08

### Added

- TUI fuzzy search: `/` ranks matches with nucleo-matcher, so a few characters
  in any order find the model (#29).
- TUI minimap: `m` toggles an overview in the top-right corner of the graph
  area; auto-hides on small terminals (#30).
- TUI SQL viewer: `v` shows the selected node's SQL, syntax-highlighted with
  syntect (#31).

New TUI dependencies (`nucleo-matcher`, `syntect`) sit behind the existing
`tui` feature.

## [0.8.0] – 2026-06-08

### Added

- Python models: `dbt.ref(...)` / `dbt.source(...)` in `.py` files become
  edges in SQL-parse mode (#27).
- Semantic Layer: `semantic_models` and `metrics` from the manifest (dbt 1.6+)
  as their own node types in every output (#26).
- `dbt-lineage macros`: macro→macro call graph (text, JSON, Mermaid) with
  orphan macros (#28).
- GitHub Action (`action.yml`): summary, diff, plan, optional lint/coverage
  SARIF and a sticky PR comment (#32).

## [0.7.3] – 2026-06-08

### Fixed

- `publish.yml` passes `--allow-dirty` to `cargo publish` so the CI runner's
  in-flight Cargo.lock touch doesn't abort the upload. The committed Cargo.lock
  stays the source of truth; this just tolerates cargo's internal resolve
  mutation during the publish step. (0.7.2's docs-pass content didn't make it
  to crates.io because of this issue; 0.7.3 is the same content with the
  workflow fix in place.)

## [0.7.2] – 2026-06-08

### Added

- `CHANGELOG.md` — per-release notes from 0.1.0 onward, generated from the
  GitHub release-page history.
- `docs/MCP.md` — cookbook for the MCP server: client setup, full tool
  reference, prompt walkthroughs, composition recipes.
- `docs/CACHE.md` — parse-cache contract: file format, version policy,
  when to delete, why it's gitignore-safe.
- Crate-level doc comment on `src/lib.rs` describing the top-level module
  layout (cli, error, graph, parser, render, mcp, tui).

### Changed

- README features section reorganized under sub-headlines (Source modes,
  Analysis subcommands, Column-level lineage, MCP server, Output,
  Interactive TUI, Filtering and node types) so the now-long capability list
  is scannable.
- "Further reading" section in README links the new docs.

## [0.7.1] – 2026-06-08

### Changed

- `propose_test` now produces minimal, comment-preserving unified diffs against
  the actual schema YAML. New line-level editor finds the column block and
  inserts in place at matching indentation; serde_yaml round-trip remains as a
  fallback. (#37)
- `unified_diff` is now context-aware (3 lines of context around the changed
  region) instead of dumping the full file as removals + additions.

## [0.7.0] – 2026-06-08

### Added

- Lint: `model-without-source` (warning, all upstream refs unresolved) and
  `circular-ref` (error, cycle detected). Both toggleable via `--disable`. (#38)
- Coverage SARIF: `column-untested` and `generic-only` join the existing
  `untested-model`. Each rule declares a `helpUri`. (#39)
- `check-manifest` reads dbt's recorded SHA-256 from `manifest.nodes.*.checksum`
  and compares against the file's actual content hash. Authoritative when
  present; mtime is fallback. Each detected `Modification` carries a
  `detection: "content-hash" | "mtime"` tag. (#41)
- **Release binaries** — new `release-binaries.yml` workflow builds prebuilt
  binaries for Linux (x86_64 + aarch64), macOS (Intel + Apple Silicon), and
  Windows (x86_64) on every `v*` tag. Each archive ships the binary, README,
  LICENSE, and BENCHMARKS plus a `.sha256` checksum.

## [0.6.0] – 2026-06-08

### Added

- AST-backed column lineage via [`sqlparser`](https://crates.io/crates/sqlparser).
  New `parser::ast_column_lineage` parses model SQL into a proper AST and emits
  column edges with correct transformation classification (`Direct`, `Aliased`,
  `Derived`). Handles aliased projections, qualified columns across JOINs,
  function applications, CTEs. Jinja preprocessing maps `{{ ref('x') }}` to
  synthetic identifiers that resolve back to graph nodes. (#35)
- `main.rs` unions the AST analyzer's output with the existing regex-based
  analyzer (`merge_column_lineage`); duplicates are deduped.

## [0.5.1] – 2026-06-08

### Added

- Bench harness (`benches/builder_bench.rs`) with criterion targets over a
  synthetic 500-model fixture. Baseline numbers committed to `BENCHMARKS.md`.
  (#36)
- Jinja+SQL lexer (`parser::lexer::strip_non_code`) — hand-rolled state machine
  tokenizes SQL into regions and blanks out comments + string literals so
  regex-based extractors don't trip over `'I prefer ref(x)'` or `-- ref(`.
  Routes through `extract_refs` and `extract_sources`. (#25)

### Changed

- Cold parse is ~15% slower due to lexer overhead (14.4 → 17 ms on the 500-model
  fixture). Correctness win.

## [0.5.0] – 2026-06-08

### Added

- Parallel parsing via [`rayon`](https://crates.io/crates/rayon). Phase 1
  (per-file ref/source/column extraction) runs across cores; phase 2 (graph
  insertion) stays sequential for deterministic ordering. (#33)
- On-disk parse cache at `<project_dir>/.dbt-lineage/cache.bin`. Keyed by blake3
  hash of file content; warm runs serve straight from cache. (#34)
- `--no-cache` global flag bypasses both load and save.

### Dependencies

- Added `rayon`, `blake3`, `bincode` (all pure Rust, no native code).

## [0.4.1] – 2026-06-08

### Changed

- `dbt-lineage mcp` falls back to SQL-parse mode when `target/manifest.json`
  isn't available — agents can work during active dev without `dbt compile`. (#21)
- `column_upstream` and `column_downstream` MCP tools consult a precomputed
  `ColumnLineage` analyzer; each hop carries its transformation kind. Falls back
  to name-matching heuristic for projects where SQL isn't parseable. (#22)
- `read_model_sql` falls back to `raw_code`/`compiled_code` stored in
  `manifest.json` when no on-disk file is readable. Response tagged with
  `source: "disk" | "manifest"`. (#23)
- `propose_test` returns an apply-ready unified diff against the located
  schema YAML (file located + serde_yaml round-trip). Idempotent. (#24)

## [0.4.0] – 2026-06-06

### Added

- Macro-aware `ref()` / `source()` extraction in SQL-parse mode. Detects simple
  Jinja wrapper macros like `{% macro smart_ref(name) %}{{ ref(name) }}{% endmacro %}`
  and treats calls to them as ref/source equivalents. (#13)
- MCP server (`dbt-lineage mcp`) with a substantial capability surface:
  - **Tools**: `summary`, `search_models`, `lineage`, `impact`,
    `get_model_details`, `read_model_sql`, `column_upstream`,
    `column_downstream`, `lineage_bundle`, `propose_test`.
  - **Resources**: `dbt-lineage://summary`, `dbt-lineage://model/<name>/sql`,
    `dbt-lineage://model/<name>/lineage.mermaid`, source/exposure JSON.
  - **Prompts**: `review-impact`, `propose-tests`, `explain-column`,
    `find-bottleneck`, `document-model`, `onboard-project`.
  (#15, #16, #17, #18, #19, #20)

## [0.3.0] – 2026-06-06

### Added

- `summary` subcommand — one-shot project overview (counts, tags, top fan-out,
  orphans). Text or JSON. (#5)
- `check-manifest` subcommand — verifies `manifest.json` freshness against
  current SQL; exits non-zero on staleness for CI gating. (#8)
- `mcp` subcommand (initial version) — stdio MCP server with `summary`,
  `search_models`, `lineage`, `impact` tools. (#3)
- `--collapse` / `--collapse=focal` — drops intermediate nodes and labels
  transitive paths with `(via N)`. Honors positional focus models. (#4)
- Global `--error-format json` — structured `{level, what, why, hint}` on
  stderr for agent/CI consumers. (#6)
- Mermaid: `--show-columns` (inline column names in node labels) and
  `--group-by directory` (Mermaid `subgraph` blocks per directory). (#7)

## [0.2.1] – 2026-06-06

### Fixed

- Panic on SQL containing multi-byte UTF-8 characters in comments or string
  literals. Three byte-indexed slice operations in `parser::columns` now use
  byte-level matching instead. (#1)

## [0.2.0] – 2026-02-07

Initial public-cut release with the core feature set: SQL-parse + manifest
mode, ASCII/DOT/JSON/Mermaid/SVG/HTML output, impact analysis, lineage diff,
column-level lineage, TUI with mouse + path highlighting.

## [0.1.0] – 2026-02-06

Initial release.
