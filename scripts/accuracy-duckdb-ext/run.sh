#!/usr/bin/env bash
# Build the DuckDB-extension fixture pipeline and check dbt-lineage on it.
#
# tests/fixtures/duckdb_extensions_project reads its inputs through table
# functions of the anofox DuckDB extensions, by name, as those extensions
# take them. This script:
#
# 1. installs the DuckDB CLI and the extensions' current builds from DuckDB's
#    community repository into the work directory (HOME points there, so
#    ~/.duckdb and shell profiles are left alone);
# 2. builds the fixture with that DuckDB: seeds from their CSV, each model's
#    SQL with its refs rendered to table names, in passes until every model
#    is built (dbt v2's DuckDB driver is older than the extensions support,
#    so dbt doesn't run the models);
# 3. runs `dbt parse` (no warehouse, no extensions) and checks
#    `dbt-lineage verify` against its manifest, and that `dbt-lineage lint`
#    reports no hidden-dependency;
# 4. compares each table's columns with
#    tests/fixtures/duckdb_extensions_expected/columns.json, which
#    tests/duckdb_extensions_test.rs checks dbt-lineage's column lineage
#    against. A difference means the extensions' output changed: update the
#    pack (src/packs/) and rerun with --update.
#
# Prints a Markdown summary on stdout and exits 1 on any failure.
#
#     scripts/accuracy-duckdb-ext/run.sh [--binary target/release/dbt-lineage]
#         [--update] [--work-dir .accuracy/duckdb-ext]
#
# Needs bash, curl, unzip and jq; no Python.

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
FIXTURE="$ROOT/tests/fixtures/duckdb_extensions_project"
EXPECTED="$ROOT/tests/fixtures/duckdb_extensions_expected/columns.json"

DBT_VERSION="2.0.14"
# The oldest DuckDB the anofox extensions support (and the newest with builds
# of all of them in the community repository).
DUCKDB_VERSION="1.5.6"
EXTENSIONS=(anofox_forecast anofox_statistics anofox_tabular anofox_similarity anofox_optimize anofox_scenario)

binary="$ROOT/target/release/dbt-lineage"
work="$ROOT/.accuracy/duckdb-ext"
update=false
while [ $# -gt 0 ]; do
    case "$1" in
    --binary) binary="$2"; shift ;;
    --work-dir) work="$2"; shift ;;
    --update) update=true ;;
    -h | --help) sed -n '2,30p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
    esac
    shift
done
binary="$(cd "$(dirname "$binary")" && pwd)/$(basename "$binary")"
mkdir -p "$work"
work="$(cd "$work" && pwd)"
export HOME="$work/home"
mkdir -p "$HOME" "$work/bin"

log() { echo "+ $*" >&2; }
failures=()
fail() { failures+=("$1"); }

# dbt, the standalone binary, pinned: only `dbt parse`.
dbt="$work/dbt/bin/dbt"
if [ "$("$dbt" --version 2>/dev/null | cut -d ' ' -f 2)" != "$DBT_VERSION" ]; then
    log "install dbt $DBT_VERSION"
    curl -fsSL https://public.cdn.getdbt.com/fs/install/install.sh |
        sh -s -- --version "$DBT_VERSION" --prefix "$work/dbt" >&2
fi

duckdb="$work/bin/duckdb-$DUCKDB_VERSION"
if [ "$("$duckdb" --version 2>/dev/null | cut -d ' ' -f 1)" != "v$DUCKDB_VERSION" ]; then
    case "$(uname -s)-$(uname -m)" in
    Linux-x86_64) asset=linux-amd64 ;;
    Linux-aarch64 | Linux-arm64) asset=linux-arm64 ;;
    Darwin-*) asset=osx-universal ;;
    *) echo "no DuckDB CLI for $(uname -s)-$(uname -m)" >&2; exit 2 ;;
    esac
    log "install duckdb $DUCKDB_VERSION ($asset)"
    curl -fsSL -o "$work/duckdb.zip" \
        "https://github.com/duckdb/duckdb/releases/download/v$DUCKDB_VERSION/duckdb_cli-$asset.zip"
    unzip -o -q "$work/duckdb.zip" -d "$work/bin"
    mv "$work/bin/duckdb" "$duckdb"
    rm "$work/duckdb.zip"
fi
# Plain output: no agent mode, no ~/.duckdbrc.
ddb() { AI_AGENT= "$duckdb" -no-init "$@"; }

load=""
installs=""
for e in "${EXTENSIONS[@]}"; do
    installs+="FORCE INSTALL $e FROM community; "
    load+="LOAD $e; "
done
log "$installs"
ddb -c "$installs" >&2
versions="$(ddb -json -c "select extension_name, extension_version from duckdb_extensions()
    where installed and extension_name like 'anofox%' order by 1" |
    jq -c 'map({(.extension_name): .extension_version}) | add')"
echo "extensions: $versions" >&2

project="$work/project"
rm -rf "$project"
cp -R "$FIXTURE" "$project"
rm -rf "$project/target" "$project/.dbt-lineage"
db="$project/target/ext_pipeline.duckdb"
mkdir -p "$project/target"

# Seeds: the CSV with dbt_project.yml's column types.
types="$(grep -A8 'column_types:' "$project/dbt_project.yml" | grep -E '^\s+[a-z_]+: [a-z]+$' |
    sed -E "s/^\s+([a-z_]+): ([a-z]+)$/'\1': '\2'/" | paste -sd, -)"
for csv in "$project"/seeds/*.csv; do
    name="$(basename "$csv" .csv)"
    ddb "$db" -c "CREATE TABLE $name AS FROM read_csv('$csv', header = true, columns = {$types})" >&2
done

# Models: refs rendered to table names (a ref inside a string becomes the
# name in the string), built in passes until none is left.
declare -A pending
while IFS= read -r -d '' f; do
    pending["$(basename "$f" .sql)"]="$f"
done < <(find "$project/models" -name '*.sql' -print0)
errors="$work/errors"
while [ ${#pending[@]} -gt 0 ]; do
    built=0
    for name in "${!pending[@]}"; do
        sql="$(sed -E "s/\{\{ *ref\( *['\"]([a-z_0-9]+)['\"] *\) *\}\}/\1/g" "${pending[$name]}")"
        if grep -q '{{\|{%' <<<"$sql"; then
            echo "unsupported Jinja in $name" >&2
            exit 2
        fi
        if ddb "$db" -c "$load CREATE OR REPLACE TABLE $name AS $sql" >/dev/null 2>"$errors.$name"; then
            unset "pending[$name]"
            rm -f "$errors.$name"
            built=$((built + 1))
        fi
    done
    [ $built -gt 0 ] || break
done
for name in "${!pending[@]}"; do
    fail "model $name doesn't build: $(grep -v '^\[anofox\]' "$errors.$name" | head -2 | tr '\n' ' ')"
done

log "dbt parse"
(cd "$project" && "$dbt" parse --profiles-dir .) >&2 || fail "dbt parse failed"
verified=ok
"$binary" verify -p "$project" --no-cache --manifest "$project/target/manifest.json" >&2 ||
    { verified=differs; fail "dbt-lineage verify: model lineage differs from dbt's"; }

# lint exits 1 on error findings; the JSON is what counts here.
hidden="$("$binary" lint -p "$project" --no-cache -o json || true)"
hidden="$(jq -c '[.findings[] | select(.rule == "hidden-dependency") | .message]' <<<"$hidden")"
while IFS= read -r message; do
    fail "lint: $message"
done < <(jq -r '.[]' <<<"$hidden")

# Only the project's tables: extensions may create their own (anofox_similarity
# keeps material_embeddings and others next to the models).
own="$(find "$project/models" "$project/seeds" \( -name '*.sql' -o -name '*.csv' \) -exec basename {} \; |
    sed -E 's/\.(sql|csv)$//' | jq -R . | jq -sc .)"
models="$(ddb -readonly -json "$db" -c "select table_name,
    list(lower(column_name) order by ordinal_position) as cols
    from information_schema.columns where table_schema = 'main' group by 1 order by 1" |
    jq -c --argjson own "$own" 'map(select(.table_name as $t | $own | index($t))) | map({(.table_name): .cols}) | add')"

if $update; then
    mkdir -p "$(dirname "$EXPECTED")"
    jq -n --arg duckdb "$DUCKDB_VERSION" --argjson extensions "$versions" --argjson models "$models" \
        '{duckdb: $duckdb, extensions: $extensions, models: $models}' >"$EXPECTED"
    echo "wrote ${EXPECTED#"$ROOT/"}" >&2
elif ! jq -e --argjson models "$models" '.models == $models' "$EXPECTED" >/dev/null; then
    fail "model columns differ from ${EXPECTED#"$ROOT/"} (extensions $(jq -c .extensions "$EXPECTED") -> $versions)"
    diff <(jq -S .models "$EXPECTED") <(jq -S . <<<"$models") >&2 || true
fi

echo "### DuckDB extension pipeline"
echo
echo "DuckDB $DUCKDB_VERSION, $(jq -r 'to_entries | map("\(.key) \(.value)") | join(", ")' <<<"$versions"); dbt $DBT_VERSION (parse)"
echo
echo "| Check | Result |"
echo "| --- | --- |"
echo "| Tables built | $(jq 'length' <<<"$models") |"
echo "| Models not built | ${#pending[@]} |"
echo "| Hidden dependencies | $(jq 'length' <<<"$hidden") |"
echo "| Model lineage vs dbt $DBT_VERSION | $verified |"

for f in "${failures[@]+"${failures[@]}"}"; do echo "FAIL: $f" >&2; done
[ ${#failures[@]} -eq 0 ]
