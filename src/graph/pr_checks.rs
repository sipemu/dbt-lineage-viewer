//! Checks scoped to a pull request: the lint findings a change introduces or
//! fixes, and what the models it adds or modifies are missing (description,
//! tests, a primary-key test, a contract on public models).

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use petgraph::Direction;
use serde::Serialize;

use super::diff::{DiffStatus, LineageDiff};
use super::governance::load_governance;
use super::lint::{lint_with_yaml, model_name, LintConfig, LintFinding};
use super::types::{LineageGraph, NodeType};
use crate::parser::yaml_schema::{project_schemas, TestDefinition};

/// Lint findings that differ between the base and head of a change, keyed by
/// (rule, node label) so the two sides compare whatever ids they use.
#[derive(Debug, Clone, Default)]
pub struct LintDelta {
    /// (rule, label) of findings only the head has.
    pub new: BTreeSet<(String, String)>,
    /// Findings only the base has.
    pub fixed: Vec<LintFinding>,
}

impl LintDelta {
    pub fn is_new(&self, f: &LintFinding) -> bool {
        self.new.contains(&key(f))
    }
}

fn key(f: &LintFinding) -> (String, String) {
    (f.rule.to_string(), f.label.clone())
}

/// Lint both sides with `config` (each with its own schema YAML) and compare.
pub fn lint_delta(
    (base_graph, base_root): (&LineageGraph, &Path),
    (head_graph, head_root): (&LineageGraph, &Path),
    config: &LintConfig,
) -> LintDelta {
    let lint_at = |graph, root: &Path| {
        lint_with_yaml(
            graph,
            root,
            &load_governance(root),
            &super::governance::load_lint_ignores(root),
            config,
        )
    };
    let base = lint_at(base_graph, base_root);
    let head = lint_at(head_graph, head_root);
    let base_keys: BTreeSet<_> = base.findings.iter().map(key).collect();
    let head_keys: BTreeSet<_> = head.findings.iter().map(key).collect();
    LintDelta {
        new: head_keys.difference(&base_keys).cloned().collect(),
        fixed: base
            .findings
            .into_iter()
            .filter(|f| !head_keys.contains(&key(f)))
            .collect(),
    }
}

/// Checks [`changed_models`] runs, in report order.
pub const MODEL_CHECKS: &[&str] = &["description", "tests", "primary-key", "contract"];

/// An added or modified model and the checks it fails.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ChangedModel {
    pub model: String,
    pub status: DiffStatus,
    /// Failed checks, from [`MODEL_CHECKS`].
    pub missing: Vec<&'static str>,
}

/// What a model's schema YAML declares about its tests.
#[derive(Debug, Default)]
struct DeclaredTests {
    any: bool,
    primary_key: bool,
}

fn declared_tests(root: &Path) -> BTreeMap<String, DeclaredTests> {
    let mut out: BTreeMap<String, DeclaredTests> = BTreeMap::new();
    for schema in project_schemas(root) {
        for ut in &schema.unit_tests {
            out.entry(ut.model.clone()).or_default().any = true;
        }
        for m in schema.models {
            let entry = out.entry(m.name.clone()).or_default();
            let model_tests: Vec<&TestDefinition> = m.tests.iter().chain(&m.data_tests).collect();
            entry.any |= !model_tests.is_empty();
            entry.primary_key |= model_tests.iter().any(|t| is_key_test(t.name()));
            for c in &m.columns {
                let names: Vec<&str> = c.all_tests().map(|t| t.name()).collect();
                entry.any |= !names.is_empty();
                entry.primary_key |= (names.contains(&"unique") && names.contains(&"not_null"))
                    || names.iter().any(|n| is_key_test(n));
            }
        }
    }
    out
}

/// A dbt unit test on, or with fixtures for, a model the diff changes: its
/// fixtures or expected rows may need updating.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TouchedUnitTest {
    pub name: String,
    /// Model the unit test runs.
    pub model: String,
    /// Changed nodes among the tested model and its `given` inputs.
    pub changed: Vec<String>,
}

/// Unit tests at `head_root` whose model or `given` inputs the diff adds,
/// modifies or removes.
pub fn touched_unit_tests(diff: &LineageDiff, head_root: &Path) -> Vec<TouchedUnitTest> {
    let changed: BTreeSet<&str> = diff
        .nodes
        .iter()
        .filter(|n| n.status != DiffStatus::Unchanged)
        .map(|n| model_name(&n.label))
        .collect();
    if changed.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::new();
    for schema in project_schemas(head_root) {
        for ut in schema.unit_tests {
            let mut hit: Vec<String> = std::iter::once(ut.model.clone())
                .chain(ut.given.iter().filter_map(|g| g.node_label()))
                .filter(|label| changed.contains(label.as_str()))
                .collect();
            hit.dedup();
            if !hit.is_empty() {
                out.push(TouchedUnitTest {
                    name: ut.name,
                    model: ut.model,
                    changed: hit,
                });
            }
        }
    }
    out.sort_by(|a, b| a.name.cmp(&b.name));
    out
}

/// Tests that establish a key on their own.
fn is_key_test(name: &str) -> bool {
    name.ends_with("unique_combination_of_columns") || name.ends_with("primary_key")
}

/// Checks for every model the diff adds or modifies (project models only),
/// using the head's graph and schema YAML at `head_root`.
pub fn changed_models(
    diff: &LineageDiff,
    head_graph: &LineageGraph,
    head_root: &Path,
) -> Vec<ChangedModel> {
    let changed: Vec<_> = diff
        .nodes
        .iter()
        .filter(|n| n.node_type == NodeType::Model.label())
        .filter(|n| matches!(n.status, DiffStatus::Added | DiffStatus::Modified))
        .collect();
    if changed.is_empty() {
        return Vec::new();
    }
    let by_id: BTreeMap<&str, _> = head_graph
        .node_indices()
        .map(|i| (head_graph[i].unique_id.as_str(), i))
        .collect();
    let tests = declared_tests(head_root);
    let gov = load_governance(head_root);

    let mut out = Vec::new();
    for n in changed {
        let Some(&idx) = by_id.get(n.unique_id.as_str()) else {
            continue;
        };
        let node = &head_graph[idx];
        if node.is_package() {
            continue;
        }
        let name = model_name(&node.label);
        let declared = tests.get(name);
        let test_nodes = head_graph
            .neighbors_directed(idx, Direction::Outgoing)
            .any(|d| head_graph[d].node_type == NodeType::Test);
        let mut missing = Vec::new();
        if node.description.as_deref().unwrap_or("").trim().is_empty() {
            missing.push("description");
        }
        if !test_nodes && !declared.is_some_and(|t| t.any) {
            missing.push("tests");
        }
        if !declared.is_some_and(|t| t.primary_key) {
            missing.push("primary-key");
        }
        if gov
            .get(name)
            .is_some_and(|g| g.access.as_deref() == Some("public") && !g.contract_enforced)
        {
            missing.push("contract");
        }
        out.push(ChangedModel {
            model: node.label.clone(),
            status: n.status,
            missing,
        });
    }
    out.sort_by(|a, b| a.model.cmp(&b.model));
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::diff::{DiffNode, DiffSummary};
    use crate::graph::lint::LintSeverity;
    use crate::graph::types::{EdgeData, EdgeType, NodeData};

    fn node(label: &str, ty: NodeType, description: Option<&str>) -> NodeData {
        NodeData {
            unique_id: format!("{}.{label}", ty.label()),
            label: label.into(),
            node_type: ty,
            file_path: None,
            description: description.map(str::to_string),
            materialization: None,
            tags: vec![],
            columns: vec![],
        }
    }

    fn diff_of(nodes: &[(&str, DiffStatus)]) -> LineageDiff {
        LineageDiff {
            base_ref: "main".into(),
            head_ref: "pr".into(),
            summary: DiffSummary {
                nodes_added: 0,
                nodes_removed: 0,
                nodes_modified: 0,
                edges_added: 0,
                edges_removed: 0,
            },
            nodes: nodes
                .iter()
                .map(|(label, status)| DiffNode {
                    unique_id: format!("model.{label}"),
                    label: label.to_string(),
                    node_type: "model".into(),
                    status: *status,
                    changes: vec![],
                })
                .collect(),
            edges: vec![],
            column_impacts: vec![],
            breaking_changes: vec![],
        }
    }

    fn project(schema: &str) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("dbt_project.yml"),
            "name: p\nversion: '1.0.0'\nconfig-version: 2\nmodel-paths: [\"models\"]\n",
        )
        .unwrap();
        std::fs::create_dir(dir.path().join("models")).unwrap();
        std::fs::write(dir.path().join("models/schema.yml"), schema).unwrap();
        dir
    }

    #[test]
    fn changed_models_report_what_is_missing() {
        let dir = project(
            r#"
models:
  - name: good
    columns:
      - name: id
        data_tests: [unique, not_null]
  - name: tested
    data_tests:
      - dbt_utils.expression_is_true: {expression: "x > 0"}
  - name: api
    access: public
    tests:
      - dbt_utils.unique_combination_of_columns: {combination_of_columns: [a, b]}
"#,
        );
        let mut g = LineageGraph::new();
        g.add_node(node("good", NodeType::Model, Some("ok")));
        g.add_node(node("tested", NodeType::Model, None));
        g.add_node(node("api", NodeType::Model, Some("api")));
        let bare = g.add_node(node("bare", NodeType::Model, Some("x")));
        let singular = g.add_node(node("assert_bare", NodeType::Test, None));
        g.add_edge(
            bare,
            singular,
            EdgeData {
                edge_type: EdgeType::Test,
            },
        );
        g.add_node(node("untouched", NodeType::Model, None));

        let diff = diff_of(&[
            ("good", DiffStatus::Added),
            ("tested", DiffStatus::Modified),
            ("api", DiffStatus::Modified),
            ("bare", DiffStatus::Added),
            ("gone", DiffStatus::Removed),
        ]);
        let got: Vec<(String, Vec<&str>)> = changed_models(&diff, &g, dir.path())
            .into_iter()
            .map(|m| (m.model, m.missing))
            .collect();
        assert_eq!(
            got,
            vec![
                ("api".to_string(), vec!["contract"]),
                ("bare".to_string(), vec!["primary-key"]),
                ("good".to_string(), vec![]),
                ("tested".to_string(), vec!["description", "primary-key"]),
            ]
        );
    }

    #[test]
    fn unit_tests_count_and_touched_ones_are_listed() {
        let dir = project(
            r#"
models:
  - name: m
    description: d
unit_tests:
  - name: ut_m
    model: m
    given:
      - input: ref('upstream')
      - input: source('raw', 'orders')
  - name: ut_other
    model: other
    given:
      - input: ref('unrelated')
"#,
        );
        let mut g = LineageGraph::new();
        g.add_node(node("m", NodeType::Model, Some("d")));
        let diff = diff_of(&[("m", DiffStatus::Modified)]);
        let checks = changed_models(&diff, &g, dir.path());
        assert_eq!(checks[0].missing, ["primary-key"]); // unit test counts as a test

        let diff = diff_of(&[("upstream", DiffStatus::Modified)]);
        let touched = touched_unit_tests(&diff, dir.path());
        assert_eq!(
            touched,
            [TouchedUnitTest {
                name: "ut_m".into(),
                model: "m".into(),
                changed: vec!["upstream".into()],
            }]
        );
    }

    #[test]
    fn lint_delta_splits_new_and_fixed() {
        let dir = project("models: []\n");
        let mut base = LineageGraph::new();
        base.add_node(node("old_dead_end", NodeType::Model, Some("d")));
        base.add_node(node("fixed_one", NodeType::Model, Some("d")));
        let mut head = LineageGraph::new();
        head.add_node(node("old_dead_end", NodeType::Model, Some("d")));
        head.add_node(node("new_dead_end", NodeType::Model, Some("d")));
        let delta = lint_delta(
            (&base, dir.path()),
            (&head, dir.path()),
            &LintConfig::default(),
        );
        assert_eq!(
            delta.new,
            BTreeSet::from([("dead-end-model".to_string(), "new_dead_end".to_string())])
        );
        assert_eq!(delta.fixed.len(), 1);
        assert_eq!(delta.fixed[0].label, "fixed_one");
        assert_eq!(delta.fixed[0].severity, LintSeverity::Info);
    }
}
