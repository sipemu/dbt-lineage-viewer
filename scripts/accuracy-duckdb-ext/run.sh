#!/usr/bin/env bash
# Build the DuckDB-extension fixture pipeline with dbt and check dbt-lineage on it.
#
# tests/fixtures/duckdb_extensions_project reads its inputs through table
# functions of the anofox DuckDB extensions (anofox_forecast,
# anofox_statistics, anofox_tabular), by name, as those extensions take them.
# This script:
#
# 1. installs dbt (the standalone binary) and the DuckDB CLI into the work
#    directory, and the extensions from DuckDB's community repository (dbt v2
#    installs `extensions:` from the core repository only). Everything runs
#    with HOME set to the work directory, so ~/.duckdb and shell profiles are
#    left alone;
# 2. runs `dbt build` on a copy of the fixture: every model and test must pass;
# 3. checks `dbt-lineage verify` against the manifest of that build (model
#    lineage as dbt v2 sees it) and that `dbt-lineage lint` reports no
#    hidden-dependency;
# 4. reads each model's columns from the DuckDB file and compares them with
#    tests/fixtures/duckdb_extensions_expected/columns.json, which
#    tests/duckdb_extensions_test.rs checks dbt-lineage's column lineage
#    against. A difference means the extensions' output changed: update
#    src/parser/table_functions.rs and rerun with --update.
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
# The DuckDB version dbt's DuckDB driver embeds: extensions are installed per
# DuckDB version (~/.duckdb/extensions/v<version>/), so they must be installed
# with this CLI version. dbt names the version it looks for when an extension
# is missing.
DUCKDB_VERSION="1.5.4"
EXTENSIONS=(anofox_forecast anofox_statistics anofox_tabular)

binary="$ROOT/target/release/dbt-lineage"
work="$ROOT/.accuracy/duckdb-ext"
update=false
while [ $# -gt 0 ]; do
    case "$1" in
    --binary) binary="$2"; shift ;;
    --work-dir) work="$2"; shift ;;
    --update) update=true ;;
    -h | --help) sed -n '2,29p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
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

# dbt, the standalone binary, pinned.
dbt="$work/dbt/bin/dbt"
if [ "$("$dbt" --version 2>/dev/null | cut -d ' ' -f 2)" != "$DBT_VERSION" ]; then
    log "install dbt $DBT_VERSION"
    curl -fsSL https://public.cdn.getdbt.com/fs/install/install.sh |
        sh -s -- --version "$DBT_VERSION" --prefix "$work/dbt" >&2
fi

# The DuckDB CLI dbt's driver matches.
duckdb="$work/bin/duckdb"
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
    rm "$work/duckdb.zip"
fi

installs=""
for e in "${EXTENSIONS[@]}"; do installs+="INSTALL $e FROM community; "; done
log "$installs"
"$duckdb" -c "$installs" >&2
versions="$("$duckdb" -json -c "select extension_name, extension_version from duckdb_extensions()
    where installed and extension_name like 'anofox%' order by 1" |
    jq -c 'map({(.extension_name): .extension_version}) | add')"
echo "extensions: $versions" >&2

project="$work/project"
rm -rf "$project"
cp -R "$FIXTURE" "$project"
rm -rf "$project/target" "$project/.dbt-lineage"

log "dbt build"
(cd "$project" && "$dbt" build --profiles-dir .) >&2 || fail "dbt build failed"

log "dbt-lineage verify"
verified=ok
"$binary" verify -p "$project" --no-cache --manifest "$project/target/manifest.json" >&2 ||
    { verified=differs; fail "dbt-lineage verify: model lineage differs from dbt's"; }

# lint exits 1 on error findings; the JSON is what counts here.
hidden="$("$binary" lint -p "$project" --no-cache -o json || true)"
hidden="$(jq -c '[.findings[] | select(.rule == "hidden-dependency") | .message]' <<<"$hidden")"
while IFS= read -r message; do
    fail "lint: $message"
done < <(jq -r '.[]' <<<"$hidden")

db="$project/target/ext_pipeline.duckdb"
models='{}'
if [ -f "$db" ]; then
    models="$("$duckdb" -readonly -json "$db" -c "select table_name,
        list(lower(column_name) order by ordinal_position) as cols
        from information_schema.columns where table_schema = 'main' group by 1 order by 1" |
        jq -c 'map({(.table_name): .cols}) | add')"
fi

if $update; then
    mkdir -p "$(dirname "$EXPECTED")"
    jq -n --arg dbt "$DBT_VERSION" --arg duckdb "$DUCKDB_VERSION" \
        --argjson extensions "$versions" --argjson models "$models" \
        '{dbt: $dbt, duckdb: $duckdb, extensions: $extensions, models: $models}' >"$EXPECTED"
    echo "wrote ${EXPECTED#"$ROOT/"}" >&2
elif ! jq -e --argjson models "$models" '.models == $models' "$EXPECTED" >/dev/null; then
    fail "model columns differ from ${EXPECTED#"$ROOT/"} (extensions $(jq -c .extensions "$EXPECTED") -> $versions)"
    diff <(jq -S .models "$EXPECTED") <(jq -S . <<<"$models") >&2 || true
fi

echo "### DuckDB extension pipeline"
echo
echo "dbt $DBT_VERSION, DuckDB $DUCKDB_VERSION, $(jq -r 'to_entries | map("\(.key) \(.value)") | join(", ")' <<<"$versions")"
echo
echo "| Check | Result |"
echo "| --- | --- |"
echo "| Models built | $(jq 'length' <<<"$models") |"
echo "| Hidden dependencies | $(jq 'length' <<<"$hidden") |"
echo "| Model lineage vs dbt $DBT_VERSION | $verified |"

for f in "${failures[@]+"${failures[@]}"}"; do echo "FAIL: $f" >&2; done
[ ${#failures[@]} -eq 0 ]
