//! A dbt pipeline on DuckDB whose models read their inputs through extension
//! table functions (tests/fixtures/duckdb_extensions_project). The columns
//! each model has when built with the extensions are in
//! tests/fixtures/duckdb_extensions_expected/columns.json, written by
//! scripts/accuracy-duckdb-ext/run.sh from a real build.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use dbt_lineage::graph::gaps::{lineage_gaps, GapReason, LineageGap};
use dbt_lineage::graph::lint::{hidden_dependency_findings, LintFinding};
use dbt_lineage::graph::types::LineageGraph;
use dbt_lineage::parser::ast_column_lineage::{
    model_output_columns, resolve_column_lineage_ast_in,
};

fn fixture() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/duckdb_extensions_project")
}

/// A copy of the fixture project to edit (and to keep the parse cache out of
/// the repository).
fn project() -> tempfile::TempDir {
    let tmp = tempfile::tempdir().unwrap();
    copy_dir(&fixture(), tmp.path());
    tmp
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name();
        if name == "target" || name == ".dbt-lineage" {
            continue;
        }
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &to.join(&name));
        } else {
            std::fs::copy(entry.path(), to.join(&name)).unwrap();
        }
    }
}

fn graph(dir: &Path) -> LineageGraph {
    let project = dbt_lineage::parser::project::DbtProject::load(dir).unwrap();
    let files =
        dbt_lineage::parser::discovery::discover_files(&project.resolve_paths(dir)).unwrap();
    dbt_lineage::graph::builder::build_graph(dir, &files).unwrap()
}

fn built_columns() -> BTreeMap<String, Vec<String>> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/duckdb_extensions_expected/columns.json");
    let json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    serde_json::from_value(json["models"].clone()).unwrap()
}

#[test]
fn model_columns_match_the_dbt_build() {
    let dir = project();
    let g = graph(dir.path());
    let inferred: BTreeMap<String, Vec<String>> = model_output_columns(&g, dir.path(), None)
        .into_iter()
        // `select *` from what dbt-lineage can't expand.
        .filter(|(_, cols)| cols != &["*"])
        .map(|(id, cols)| (id.trim_start_matches("model.").to_string(), cols))
        .collect();
    let built = built_columns();
    for (model, cols) in &inferred {
        assert_eq!(Some(cols), built.get(model), "columns of {model}");
    }
    // Every model but the one reading a table function dbt-lineage doesn't
    // know (and the seed, whose columns come from its CSV).
    let missing: Vec<&String> = built
        .keys()
        .filter(|m| !inferred.contains_key(*m))
        .collect();
    assert_eq!(missing, ["sales", "sales_features"]);
}

#[test]
fn column_lineage_passes_through_table_functions() {
    let dir = project();
    let g = graph(dir.path());
    let lineage = resolve_column_lineage_ast_in(&g, dir.path());
    let edges: Vec<String> = lineage
        .edges
        .iter()
        .map(|e| {
            format!(
                "{}.{} <- {}.{} {}",
                e.target_node.trim_start_matches("model."),
                e.target_column,
                e.source_node.trim_start_matches("model."),
                e.source_column,
                e.confidence.label()
            )
        })
        .collect();
    for want in [
        // ts_fill_gaps_by('{{ ref("stg_sales") }}', ...)
        "weekly_filled.qty <- stg_sales.qty Direct",
        // ts_forecast_by('weekly_filled', material, week, qty, ...)
        "demand_forecast.material <- weekly_filled.material Direct",
        "demand_forecast.ds <- weekly_filled.week Aliased",
        "demand_forecast.yhat <- weekly_filled.qty Derived",
        "forecast_report.qty_forecast <- demand_forecast.yhat Aliased",
        // ts_stats_by(stg_sales, ...)
        "sales_stats.mean_qty <- stg_sales.qty Derived",
        // ts_drop_constant_by keeps the input columns
        "sales_clean.price <- stg_sales.price Direct",
        // ols_fit_predict_by(..., qty, [price, promo], ...)
        "price_model.yhat <- sales_clean.price Derived",
        "price_model.yhat <- sales_clean.promo Derived",
        "price_model.week <- sales_clean.week Direct",
        // null_rate('stg_sales', 'qty', ...)
        "qty_null_check.null_rate <- stg_sales.qty Derived",
        "material_outlook.qty_next_4w <- forecast_report.qty_forecast Derived",
    ] {
        assert!(
            edges.iter().any(|e| e == want),
            "missing {want}\n{edges:#?}"
        );
    }
    assert!(!edges.iter().any(|e| e.starts_with("sales_features.")));
}

#[test]
fn unknown_table_functions_are_lineage_gaps() {
    let dir = project();
    let g = graph(dir.path());
    assert_eq!(
        lineage_gaps(&g, dir.path(), g.node_indices()),
        [LineageGap {
            model: "sales_features".into(),
            reasons: vec![GapReason::TableFunction("ts_features_by()".into())],
        }]
    );
}

fn hidden(dir: &Path) -> Vec<(String, String)> {
    let g = graph(dir);
    let mut out: Vec<(String, String)> = hidden_dependency_findings(&g, dir)
        .into_iter()
        .map(|f: LintFinding| (f.label, f.message))
        .collect();
    out.sort();
    out
}

#[test]
fn dropping_a_depends_on_is_a_hidden_dependency() {
    let dir = project();
    assert!(hidden(dir.path()).is_empty());

    for model in ["forecast/demand_forecast.sql", "stats/sales_stats.sql"] {
        let path = dir.path().join("models").join(model);
        let sql = std::fs::read_to_string(&path).unwrap();
        let without: String = sql
            .lines()
            .filter(|l| !l.contains("depends_on"))
            .map(|l| format!("{l}\n"))
            .collect();
        std::fs::write(&path, without).unwrap();
    }
    let found = hidden(dir.path());
    let labels: Vec<&str> = found.iter().map(|(l, _)| l.as_str()).collect();
    assert_eq!(labels, ["demand_forecast", "sales_stats"]);
    assert!(found[0]
        .1
        .contains("passes 'weekly_filled' to ts_forecast_by() without ref('weekly_filled')"));
    assert!(found[1]
        .1
        .contains("passes 'stg_sales' to ts_stats_by() without ref('stg_sales')"));
}

static CALL: std::sync::LazyLock<regex::Regex> =
    std::sync::LazyLock::new(|| regex::Regex::new(r"\b([a-z_0-9]+)\s*\(").unwrap());

/// Table functions the fixture's models call.
fn called_functions(dir: &Path, out: &mut std::collections::BTreeSet<String>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            called_functions(&path, out);
        } else if path.extension().is_some_and(|e| e == "sql") {
            let sql = std::fs::read_to_string(&path).unwrap();
            out.extend(CALL.captures_iter(&sql).map(|c| c[1].to_string()));
        }
    }
}

#[test]
fn every_pack_function_is_built() {
    let mut called = std::collections::BTreeSet::new();
    called_functions(&fixture().join("models"), &mut called);
    for pack in dbt_lineage::parser::packs::builtin() {
        for def in &pack.functions {
            for name in &def.names {
                // `ci: false`: missing from the builds CI installs.
                assert_eq!(
                    called.contains(name),
                    def.ci,
                    "{}: {name} (ci: {}); a model calling it belongs in \
                     tests/fixtures/duckdb_extensions_project/models/registry",
                    pack.name,
                    def.ci
                );
            }
        }
    }
}

#[test]
fn packs_follow_the_project() {
    // The fixture's profile loads the anofox extensions: detected.
    let dir = project();
    assert!(lineage_gaps(&graph(dir.path()), dir.path(), [].into_iter()).is_empty());
    let detected = model_output_columns(&graph(dir.path()), dir.path(), None);
    assert!(detected.contains_key("model.demand_forecast"));

    // Turned off in dbt-lineage.yml: the functions are unknown, lineage
    // stops there and the models are gaps.
    std::fs::write(
        dir.path().join("dbt-lineage.yml"),
        "table_functions:\n  packs: []\n",
    )
    .unwrap();
    let g = graph(dir.path());
    let off = model_output_columns(&g, dir.path(), None);
    assert!(off
        .get("model.demand_forecast")
        .is_none_or(|cols| cols == &["*"]));
    let gaps = lineage_gaps(&g, dir.path(), g.node_indices());
    assert!(gaps.iter().any(|gap| gap.model == "demand_forecast"
        && gap.reasons == [GapReason::TableFunction("ts_forecast_by()".into())]));
    // Strings naming a model are still hidden dependencies without the pack.
    let sql = dir.path().join("models/forecast/demand_forecast.sql");
    let text = std::fs::read_to_string(&sql).unwrap();
    std::fs::write(
        &sql,
        text.lines()
            .filter(|l| !l.contains("depends_on"))
            .collect::<Vec<_>>()
            .join("\n"),
    )
    .unwrap();
    assert_eq!(hidden(dir.path()).len(), 1);
}
