//! MCP tools for building and checking a pipeline: lint, lineage gaps, a
//! model's (draft) columns and the table functions the project knows. They
//! read the project from disk on every call, so an agent sees its own edits.

use std::collections::BTreeSet;
use std::path::Path;

use anyhow::{anyhow, Result};
use petgraph::stable_graph::NodeIndex;
use petgraph::visit::EdgeRef;
use petgraph::Direction;
use serde_json::{json, Value};

use crate::graph::types::*;
use crate::mcp::server::McpContext;

pub fn specs() -> Vec<super::tools::ToolSpec> {
    use super::tools::ToolSpec;
    vec![
        ToolSpec {
            name: "lint",
            description: "Lint findings (dbt-lineage.yml settings apply), for the whole project or the given models: undefined refs, cycles, tables read by name without ref() (hidden-dependency), missing descriptions, ... Reads the project from disk.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "models": {"type": "array", "items": {"type": "string"}, "description": "Only findings on these models."}
                }
            }),
        },
        ToolSpec {
            name: "lineage_gaps",
            description: "Models whose lineage dbt-lineage can't fully see (refs computed at render time, SQL written by Jinja, columns from warehouse data or from a table function it doesn't know). Reads the project from disk.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "models": {"type": "array", "items": {"type": "string"}}
                }
            }),
        },
        ToolSpec {
            name: "check_model",
            description: "Check a model before running dbt: the columns it will have and the upstream columns each reads (through CTEs, joins and known table functions), refs to nothing, tables it reads without ref() and lineage gaps. Pass `sql` to check a draft without writing it (a new model, or a change to an existing one); without it the file on disk is checked.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "model": {"type": "string", "description": "Model name (new or existing)."},
                    "sql": {"type": "string", "description": "Draft SQL of the model; default: its file."}
                },
                "required": ["model"]
            }),
        },
        ToolSpec {
            name: "table_functions",
            description: "Table functions the project knows (from the packs its profile uses and dbt-lineage.yml): which argument names the input table and which columns each returns. Without `name`, lists them.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "name": {"type": "string", "description": "A function to describe."}
                }
            }),
        },
    ]
}

pub fn call(ctx: &McpContext, name: &str, args: &Value) -> Option<Result<Value>> {
    let root = ctx.project_dir.as_path();
    Some(match name {
        "lint" => lint(root, args),
        "lineage_gaps" => lineage_gaps(root, args),
        "check_model" => check_model(root, args),
        "table_functions" => table_functions(root, args),
        _ => return None,
    })
}

/// The project as it is on disk now (SQL-parse mode).
fn fresh_graph(root: &Path) -> Result<LineageGraph> {
    let project = crate::parser::project::DbtProject::load(root)?;
    let paths = project.resolve_paths(root);
    let files = crate::parser::discovery::discover_files_with_packages(root, &paths)?;
    crate::graph::builder::build_graph(root, &files)
}

/// `models` argument: names to keep, `None` for all.
fn model_filter(args: &Value) -> Option<BTreeSet<String>> {
    args.get("models")?.as_array().map(|a| {
        a.iter()
            .filter_map(|m| m.as_str().map(str::to_string))
            .collect()
    })
}

fn lint(root: &Path, args: &Value) -> Result<Value> {
    let graph = fresh_graph(root)?;
    let config = crate::config::Config::load(root)?.lint_config::<String>(&[], &[])?;
    let mut report = crate::graph::lint::lint_with_yaml(
        &graph,
        root,
        &crate::graph::governance::load_governance(root),
        &crate::graph::governance::load_lint_ignores(root),
        &config,
    );
    if let Some(keep) = model_filter(args) {
        report
            .findings
            .retain(|f| keep.contains(&f.label) || f.label.is_empty());
    }
    use crate::graph::lint::LintSeverity::*;
    Ok(json!({
        "errors": report.count_by_severity(Error),
        "warnings": report.count_by_severity(Warning),
        "findings": report.findings,
    }))
}

fn lineage_gaps(root: &Path, args: &Value) -> Result<Value> {
    let graph = fresh_graph(root)?;
    let keep = model_filter(args);
    let nodes: Vec<NodeIndex> = graph
        .node_indices()
        .filter(|&i| keep.as_ref().is_none_or(|k| k.contains(&graph[i].label)))
        .collect();
    let gaps = crate::graph::gaps::lineage_gaps(&graph, root, nodes);
    Ok(json!({
        "gaps": gaps
            .iter()
            .map(|g| json!({"model": g.model, "reasons": g.reasons}))
            .collect::<Vec<_>>(),
    }))
}

/// `graph` with `model` (added when new) reading what `sql` refs.
fn with_draft(
    mut graph: LineageGraph,
    model: &str,
    sql: &str,
) -> (LineageGraph, NodeIndex, bool, Vec<String>) {
    let existing = graph
        .node_indices()
        .find(|&i| graph[i].node_type == NodeType::Model && graph[i].label == model);
    let idx = existing.unwrap_or_else(|| {
        graph.add_node(NodeData {
            unique_id: format!("model.{model}"),
            label: model.to_string(),
            node_type: NodeType::Model,
            file_path: None,
            description: None,
            materialization: None,
            tags: Vec::new(),
            columns: Vec::new(),
        })
    });
    // The draft's refs replace the file's.
    let old: Vec<_> = graph
        .edges_directed(idx, Direction::Incoming)
        .filter(|e| matches!(e.weight().edge_type, EdgeType::Ref | EdgeType::Source))
        .map(|e| e.id())
        .collect();
    for e in old {
        graph.remove_edge(e);
    }
    let mut unresolved = Vec::new();
    for r in crate::parser::sql::extract_refs(sql) {
        let label = match &r.version {
            Some(v) => format!("{}.v{v}", r.name),
            None => r.name.clone(),
        };
        let found = graph.node_indices().find(|&i| {
            matches!(
                graph[i].node_type,
                NodeType::Model | NodeType::Seed | NodeType::Snapshot
            ) && (graph[i].label == label
                || (r.version.is_none() && graph[i].label.starts_with(&format!("{}.v", r.name))))
        });
        match found {
            Some(up) if up != idx => {
                graph.add_edge(
                    up,
                    idx,
                    EdgeData {
                        edge_type: EdgeType::Ref,
                    },
                );
            }
            Some(_) => {}
            None => unresolved.push(format!("ref('{}')", r.name)),
        }
    }
    for s in crate::parser::sql::extract_sources(sql) {
        let id = format!("source.{}.{}", s.source_name, s.table_name);
        match graph.node_indices().find(|&i| graph[i].unique_id == id) {
            Some(up) => {
                graph.add_edge(
                    up,
                    idx,
                    EdgeData {
                        edge_type: EdgeType::Source,
                    },
                );
            }
            None => unresolved.push(format!("source('{}', '{}')", s.source_name, s.table_name)),
        }
    }
    (graph, idx, existing.is_none(), unresolved)
}

fn check_model(root: &Path, args: &Value) -> Result<Value> {
    let model = args
        .get("model")
        .and_then(|v| v.as_str())
        .ok_or_else(|| anyhow!("'model' is required"))?;
    let graph = fresh_graph(root)?;
    let sql = match args.get("sql").and_then(|v| v.as_str()) {
        Some(sql) => sql.to_string(),
        None => {
            let path = graph
                .node_indices()
                .find(|&i| graph[i].label == model)
                .and_then(|i| graph[i].file_path.clone())
                .ok_or_else(|| anyhow!("model '{model}' not found; pass `sql` for a new model"))?;
            std::fs::read_to_string(root.join(path))?
        }
    };
    let (graph, idx, new_model, unresolved) = with_draft(graph, model, &sql);
    let lineage = crate::parser::ast_column_lineage::draft_column_lineage(&graph, root, idx, &sql);
    let columns: Vec<Value> = match &lineage.columns {
        Some(cols) => cols
            .iter()
            .map(|c| {
                let from: Vec<Value> = lineage
                    .edges
                    .iter()
                    .filter(|e| &e.target_column == c)
                    .map(|e| {
                        json!({"node": e.source_node, "column": e.source_column, "how": e.confidence.label()})
                    })
                    .collect();
                json!({"name": c, "from": from})
            })
            .collect(),
        None => Vec::new(),
    };
    let reads: BTreeSet<String> = graph
        .edges_directed(idx, Direction::Incoming)
        .map(|e| graph[e.source()].unique_id.clone())
        .collect();
    let functions = crate::parser::packs::for_project(root);
    Ok(json!({
        "model": model,
        "new_model": new_model,
        "parses": crate::parser::ast_column_lineage::plain_query(&sql).is_some(),
        "reads": reads,
        "unresolved": unresolved,
        "columns_known": lineage.columns.is_some(),
        "columns": columns,
        "hidden_dependencies": crate::graph::lint::hidden_dependencies_in(&graph, root, idx, &sql)
            .into_iter()
            .map(|f| f.message)
            .collect::<Vec<_>>(),
        "gaps": crate::graph::gaps::gap_reasons(&sql, &functions),
    }))
}

fn table_functions(root: &Path, args: &Value) -> Result<Value> {
    let functions = crate::parser::packs::for_project(root);
    match args.get("name").and_then(|v| v.as_str()) {
        Some(name) => {
            let f = functions.get(name).ok_or_else(|| {
                anyhow!(
                    "'{name}' is not a known table function of this project (packs: {:?}); declare it in dbt-lineage.yml (docs/TABLE_FUNCTIONS.md)",
                    functions.packs()
                )
            })?;
            // One entry per form (a batch form may return other columns).
            Ok(json!({"name": f[0].name, "forms": f}))
        }
        None => {
            let mut names: Vec<&str> = functions.names().collect();
            names.sort();
            Ok(json!({"packs": functions.packs(), "functions": names}))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn ctx(dir: &Path) -> McpContext {
        McpContext {
            graph: fresh_graph(dir).unwrap(),
            project_dir: dir.to_path_buf(),
            manifest_sql: Default::default(),
            column_lineage: Default::default(),
        }
    }

    fn fixture() -> tempfile::TempDir {
        let src = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/duckdb_extensions_project");
        let tmp = tempfile::tempdir().unwrap();
        copy(&src, tmp.path());
        tmp
    }

    fn copy(from: &Path, to: &Path) {
        std::fs::create_dir_all(to).unwrap();
        for e in std::fs::read_dir(from).unwrap().map(Result::unwrap) {
            if e.file_name() == "target" || e.file_name() == ".dbt-lineage" {
                continue;
            }
            if e.file_type().unwrap().is_dir() {
                copy(&e.path(), &to.join(e.file_name()));
            } else {
                std::fs::copy(e.path(), to.join(e.file_name())).unwrap();
            }
        }
    }

    fn run(ctx: &McpContext, tool: &str, args: Value) -> Value {
        call(ctx, tool, &args).unwrap().unwrap()
    }

    #[test]
    fn check_model_on_a_new_draft() {
        let dir = fixture();
        let c = ctx(dir.path());
        let out = run(
            &c,
            "check_model",
            json!({"model": "next_quarter", "sql":
                "select material, ds as week, yhat from ts_forecast_by('{{ ref(\"weekly_filled\") }}', material, week, qty, 'Naive', 13, '1w', MAP{})"}),
        );
        assert_eq!(out["new_model"], true);
        assert_eq!(out["reads"], json!(["model.weekly_filled"]));
        assert_eq!(out["columns_known"], true);
        let cols: Vec<&str> = out["columns"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| c["name"].as_str().unwrap())
            .collect();
        assert_eq!(cols, ["material", "week", "yhat"]);
        assert_eq!(
            out["columns"][1]["from"],
            json!([{"node": "model.weekly_filled", "column": "week", "how": "Direct"}])
        );
        assert_eq!(out["hidden_dependencies"], json!([]));
        assert_eq!(out["gaps"], json!([]));
    }

    #[test]
    fn check_model_reports_what_dbt_would_miss() {
        let dir = fixture();
        let c = ctx(dir.path());
        let out = run(
            &c,
            "check_model",
            json!({"model": "demand_forecast", "sql":
                "select * from ts_forecast_by('weekly_filled', material, week, qty, 'Naive', 4, '1w', MAP{}) \
                 join {{ ref('nope') }} using (material) join classify_to_catalogue('items', 'catalogue') on true"}),
        );
        assert_eq!(out["new_model"], false);
        assert_eq!(out["unresolved"], json!(["ref('nope')"]));
        assert!(out["hidden_dependencies"][0]
            .as_str()
            .unwrap()
            .contains("passes 'weekly_filled' to ts_forecast_by()"));
        assert_eq!(
            out["gaps"],
            json!([{"kind": "table_function", "detail": "classify_to_catalogue()"}])
        );
        // Without `sql`, the file on disk.
        let disk = run(&c, "check_model", json!({"model": "demand_forecast"}));
        assert_eq!(disk["hidden_dependencies"], json!([]));
        assert_eq!(disk["columns"].as_array().unwrap().len(), 7);
    }

    #[test]
    fn lint_and_gaps_see_edits_on_disk() {
        let dir = fixture();
        let c = ctx(dir.path());
        let lint = run(&c, "lint", json!({"models": ["sales_stats"]}));
        assert_eq!(lint["warnings"], 0);
        let path = dir.path().join("models/stats/sales_stats.sql");
        let sql = std::fs::read_to_string(&path).unwrap();
        let without: Vec<&str> = sql.lines().filter(|l| !l.contains("depends_on")).collect();
        std::fs::write(&path, without.join("\n")).unwrap();
        // Same server, no restart.
        let lint = run(&c, "lint", json!({"models": ["sales_stats"]}));
        assert_eq!(lint["warnings"], 1);
        assert_eq!(lint["findings"][0]["rule"], "hidden-dependency");

        let gaps = run(&c, "lineage_gaps", json!({}));
        assert_eq!(
            gaps["gaps"],
            json!([{"model": "sales_features", "reasons": [{"kind": "table_function", "detail": "ts_features_by()"}]}])
        );
    }

    #[test]
    fn table_functions_lists_and_describes() {
        let dir = fixture();
        let c = ctx(dir.path());
        let all = run(&c, "table_functions", json!({}));
        assert_eq!(
            all["packs"],
            json!([
                "anofox_forecast",
                "anofox_statistics",
                "anofox_tabular",
                "anofox_similarity",
                "anofox_optimize",
                "anofox_scenario",
                "duckdb"
            ])
        );
        assert!(all["functions"]
            .as_array()
            .unwrap()
            .contains(&json!("ts_forecast_by")));
        let f = run(
            &c,
            "table_functions",
            json!({"name": "anofox_fcst_ts_forecast_by"}),
        );
        assert_eq!(f["name"], "ts_forecast_by");
        assert_eq!(
            f["forms"][0]["output"][2],
            json!({"renamed": ["ds", {"arg": 2}]})
        );
        let err = call(&c, "table_functions", &json!({"name": "nope"}))
            .unwrap()
            .unwrap_err();
        assert!(err.to_string().contains("dbt-lineage.yml"));
    }
}
