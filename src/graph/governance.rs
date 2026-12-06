//! dbt model governance: access levels, groups, contracts and versions.
//!
//! Read from schema YAML (`access`, `group`, `config.contract.enforced`,
//! column `data_type`, `versions`) and used for two checks:
//! - lint: refs to `access: private` models from outside their group, which
//!   dbt rejects at parse time;
//! - diff: changes that break consumers of a governed model (contract
//!   columns removed or retyped, contract dropped, access narrowed, versions
//!   or governed models removed).

use std::collections::BTreeMap;
use std::path::Path;

use petgraph::visit::{EdgeRef, IntoEdgeReferences};
use serde::Serialize;

use super::lint::{LintFinding, LintSeverity};
use super::types::{EdgeType, LineageGraph, NodeType};
use crate::parser::yaml_schema::{lint_ignores, SchemaFile};

/// Governance settings of one model.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ModelGovernance {
    pub access: Option<String>,
    pub group: Option<String>,
    pub contract_enforced: bool,
    /// Columns declared in YAML with their `data_type`, in file order.
    pub columns: Vec<(String, Option<String>)>,
    pub versions: Vec<String>,
    /// `deprecation_date` of the model (`YYYY-MM-DD…`).
    pub deprecation_date: Option<String>,
    /// Version → its own `deprecation_date`.
    pub version_deprecations: BTreeMap<String, String>,
}

impl ModelGovernance {
    /// Governed models are the ones other teams may depend on.
    fn is_governed(&self) -> bool {
        self.contract_enforced
            || matches!(self.access.as_deref(), Some("public" | "protected"))
            || !self.versions.is_empty()
    }
}

/// Model name → governance settings.
pub type Governance = BTreeMap<String, ModelGovernance>;

/// Every parseable schema YAML of the project at `root`.
fn schema_files(root: &Path) -> Vec<SchemaFile> {
    let Ok(project) = crate::parser::project::DbtProject::load(root) else {
        return Vec::new();
    };
    let paths = project.resolve_paths(root);
    let Ok(files) = crate::parser::discovery::discover_files(&paths) else {
        return Vec::new();
    };
    files
        .yaml_files
        .iter()
        .filter_map(|path| std::fs::read_to_string(path).ok())
        .filter_map(|content| crate::parser::yaml_schema::parse_schema_file(&content).ok())
        .collect()
}

/// A YAML scalar (`2025-01-01`, quoted or not) as text.
fn scalar_string(v: &serde_yaml::Value) -> String {
    match v {
        serde_yaml::Value::String(s) => s.clone(),
        other => serde_yaml::to_string(other)
            .unwrap_or_default()
            .trim()
            .to_string(),
    }
}

/// Node label → lint rules its YAML `meta: {dbt_lineage: {ignore: [...]}}`
/// turns off for that node. Models are keyed by name, source tables by
/// `source.table`.
pub fn load_lint_ignores(root: &Path) -> BTreeMap<String, Vec<String>> {
    let mut out = BTreeMap::new();
    for schema in schema_files(root) {
        for m in schema.models {
            let rules = lint_ignores([
                m.meta.as_ref(),
                m.config.as_ref().and_then(|c| c.meta.as_ref()),
            ]);
            if !rules.is_empty() {
                out.insert(m.name, rules);
            }
        }
        for src in schema.sources {
            let inherited = lint_ignores([
                src.meta.as_ref(),
                src.config.as_ref().and_then(|c| c.meta.as_ref()),
            ]);
            for t in src.tables {
                let mut rules = inherited.clone();
                rules.extend(lint_ignores([
                    t.meta.as_ref(),
                    t.config.as_ref().and_then(|c| c.meta.as_ref()),
                ]));
                if !rules.is_empty() {
                    out.insert(format!("{}.{}", src.name, t.name), rules);
                }
            }
        }
    }
    out
}

/// Collect governance settings from every schema YAML of the project at `root`.
/// Unreadable projects yield an empty map.
pub fn load_governance(root: &Path) -> Governance {
    let mut gov = Governance::new();
    for schema in schema_files(root) {
        for m in schema.models {
            let config = m.config.unwrap_or_default();
            let versions = m.versions.iter().map(|v| scalar_string(&v.v)).collect();
            let version_deprecations = m
                .versions
                .iter()
                .filter_map(|v| {
                    let d = v.deprecation_date.as_ref()?;
                    Some((scalar_string(&v.v), scalar_string(d)))
                })
                .collect();
            gov.insert(
                m.name,
                ModelGovernance {
                    access: m.access.or(config.access).map(|a| a.to_lowercase()),
                    group: m.group.or(config.group),
                    contract_enforced: config.contract.is_some_and(|c| c.enforced),
                    columns: m
                        .columns
                        .into_iter()
                        .map(|c| (c.name.to_lowercase(), c.data_type))
                        .collect(),
                    versions,
                    deprecation_date: m.deprecation_date.as_ref().map(scalar_string),
                    version_deprecations,
                },
            );
        }
    }
    gov
}

/// Lint findings for refs to private models from outside their group.
pub fn private_ref_findings(graph: &LineageGraph, gov: &Governance) -> Vec<LintFinding> {
    let mut findings = Vec::new();
    for edge in graph.edge_references() {
        if edge.weight().edge_type != EdgeType::Ref {
            continue;
        }
        let (upstream, downstream) = (&graph[edge.source()], &graph[edge.target()]);
        if downstream.node_type != NodeType::Model {
            continue;
        }
        let Some(target) = gov.get(&upstream.label) else {
            continue;
        };
        if target.access.as_deref() != Some("private") {
            continue;
        }
        let caller_group = gov.get(&downstream.label).and_then(|g| g.group.as_deref());
        if caller_group.is_some() && caller_group == target.group.as_deref() {
            continue;
        }
        findings.push(LintFinding {
            rule: "private-ref",
            severity: LintSeverity::Error,
            unique_id: downstream.unique_id.clone(),
            label: downstream.label.clone(),
            message: format!(
                "Model '{}' refs private model '{}' (group '{}') from outside that group.",
                downstream.label,
                upstream.label,
                target.group.as_deref().unwrap_or("none")
            ),
        });
    }
    findings.sort_by(|a, b| (&a.label, &a.message).cmp(&(&b.label, &b.message)));
    findings
}

/// A change that can break consumers of a governed model.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BreakingChange {
    pub model: String,
    /// `model-removed`, `contract-removed`, `contract-column-removed`,
    /// `contract-type-changed`, `access-narrowed` or `version-removed`.
    pub kind: &'static str,
    pub detail: String,
}

fn access_rank(access: Option<&str>) -> u8 {
    match access {
        Some("public") => 2,
        Some("protected") | None => 1, // dbt's default access is protected
        _ => 0,
    }
}

/// Breaking changes between the base and head governance of a project.
/// `head_models` are the model names that exist in the head graph.
pub fn breaking_changes(
    base: &Governance,
    head: &Governance,
    head_graph: &LineageGraph,
) -> Vec<BreakingChange> {
    let head_models: std::collections::HashSet<&str> = head_graph
        .node_indices()
        .filter(|&i| head_graph[i].node_type == NodeType::Model)
        .map(|i| head_graph[i].label.as_str())
        .collect();
    let mut out = Vec::new();
    for (name, b) in base {
        if !b.is_governed() {
            continue;
        }
        let change = |kind, detail: String| BreakingChange {
            model: name.clone(),
            kind,
            detail,
        };
        let Some(h) = head
            .get(name)
            .filter(|_| head_models.contains(name.as_str()))
        else {
            if !head_models.contains(name.as_str()) {
                out.push(change("model-removed", "governed model was removed".into()));
            }
            continue;
        };
        if b.contract_enforced && !h.contract_enforced {
            out.push(change(
                "contract-removed",
                "contract is no longer enforced".into(),
            ));
        }
        if b.contract_enforced && h.contract_enforced {
            for (col, base_type) in &b.columns {
                match h.columns.iter().find(|(c, _)| c == col) {
                    None => out.push(change(
                        "contract-column-removed",
                        format!("column `{col}` removed from the contract"),
                    )),
                    Some((_, head_type)) => {
                        let norm = |t: &Option<String>| t.as_ref().map(|t| t.trim().to_lowercase());
                        if base_type.is_some() && norm(base_type) != norm(head_type) {
                            out.push(change(
                                "contract-type-changed",
                                format!(
                                    "column `{col}`: {} -> {}",
                                    base_type.as_deref().unwrap_or("?"),
                                    head_type.as_deref().unwrap_or("none")
                                ),
                            ));
                        }
                    }
                }
            }
        }
        if access_rank(h.access.as_deref()) < access_rank(b.access.as_deref()) {
            out.push(change(
                "access-narrowed",
                format!(
                    "access {} -> {}",
                    b.access.as_deref().unwrap_or("protected"),
                    h.access.as_deref().unwrap_or("protected")
                ),
            ));
        }
        for v in b.versions.iter().filter(|v| !h.versions.contains(v)) {
            out.push(change("version-removed", format!("version {v} removed")));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::types::{EdgeData, NodeData};

    fn node(label: &str) -> NodeData {
        NodeData {
            unique_id: format!("model.{label}"),
            label: label.into(),
            node_type: NodeType::Model,
            file_path: None,
            description: None,
            materialization: None,
            tags: vec![],
            columns: vec![],
        }
    }

    fn gov(entries: &[(&str, ModelGovernance)]) -> Governance {
        entries
            .iter()
            .map(|(n, g)| (n.to_string(), g.clone()))
            .collect()
    }

    fn graph_of(labels: &[&str], refs: &[(&str, &str)]) -> LineageGraph {
        let mut g = LineageGraph::new();
        let idx: BTreeMap<&str, _> = labels.iter().map(|l| (*l, g.add_node(node(l)))).collect();
        for (up, down) in refs {
            g.add_edge(
                idx[up],
                idx[down],
                EdgeData {
                    edge_type: EdgeType::Ref,
                },
            );
        }
        g
    }

    #[test]
    fn private_refs_outside_group_are_errors() {
        let g = graph_of(
            &["core", "same_team", "other_team"],
            &[("core", "same_team"), ("core", "other_team")],
        );
        let private = ModelGovernance {
            access: Some("private".into()),
            group: Some("finance".into()),
            ..Default::default()
        };
        let finance = ModelGovernance {
            group: Some("finance".into()),
            ..Default::default()
        };
        let findings = private_ref_findings(&g, &gov(&[("core", private), ("same_team", finance)]));
        assert_eq!(findings.len(), 1);
        assert_eq!(findings[0].label, "other_team");
        assert_eq!(findings[0].rule, "private-ref");
        assert_eq!(findings[0].severity, LintSeverity::Error);
    }

    #[test]
    fn contract_access_and_version_changes() {
        let contracted = |cols: &[(&str, &str)], access: &str, versions: &[&str]| ModelGovernance {
            access: Some(access.into()),
            group: None,
            contract_enforced: true,
            columns: cols
                .iter()
                .map(|(c, t)| (c.to_string(), Some(t.to_string())))
                .collect(),
            versions: versions.iter().map(|v| v.to_string()).collect(),
            ..Default::default()
        };
        let base = gov(&[
            (
                "orders",
                contracted(
                    &[("id", "int"), ("amount", "numeric"), ("note", "text")],
                    "public",
                    &["1", "2"],
                ),
            ),
            ("gone", contracted(&[("id", "int")], "public", &[])),
            ("loose", ModelGovernance::default()),
        ]);
        let head = gov(&[(
            "orders",
            contracted(&[("id", "INT"), ("amount", "float")], "protected", &["2"]),
        )]);
        let g = graph_of(&["orders", "loose"], &[]);
        let changes = breaking_changes(&base, &head, &g);
        let kinds: Vec<(&str, &str)> = changes.iter().map(|c| (c.model.as_str(), c.kind)).collect();
        assert_eq!(
            kinds,
            vec![
                ("gone", "model-removed"),
                ("orders", "contract-type-changed"),
                ("orders", "contract-column-removed"),
                ("orders", "access-narrowed"),
                ("orders", "version-removed"),
            ]
        );
    }

    #[test]
    fn dropping_a_contract_is_breaking() {
        let base = gov(&[(
            "m",
            ModelGovernance {
                contract_enforced: true,
                ..Default::default()
            },
        )]);
        let head = gov(&[("m", ModelGovernance::default())]);
        let changes = breaking_changes(&base, &head, &graph_of(&["m"], &[]));
        assert_eq!(changes[0].kind, "contract-removed");
    }

    #[test]
    fn loads_governance_from_yaml() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path();
        std::fs::create_dir_all(p.join("models")).unwrap();
        std::fs::write(p.join("dbt_project.yml"), "name: p\nversion: '1'\n").unwrap();
        std::fs::write(
            p.join("models/schema.yml"),
            r#"version: 2
models:
  - name: orders
    access: public
    group: finance
    config:
      contract: {enforced: true}
    columns:
      - name: ID
        data_type: int
    versions:
      - v: 1
      - v: 2
"#,
        )
        .unwrap();
        let g = load_governance(p);
        let o = &g["orders"];
        assert_eq!(o.access.as_deref(), Some("public"));
        assert_eq!(o.group.as_deref(), Some("finance"));
        assert!(o.contract_enforced);
        assert_eq!(o.columns, vec![("id".to_string(), Some("int".to_string()))]);
        assert_eq!(o.versions, vec!["1", "2"]);
    }

    #[test]
    fn meta_ignores_and_deprecations_from_yaml() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("dbt_project.yml"),
            "name: p\nversion: '1.0.0'\nconfig-version: 2\nmodel-paths: [\"models\"]\n",
        )
        .unwrap();
        std::fs::create_dir(dir.path().join("models")).unwrap();
        std::fs::write(
            dir.path().join("models/schema.yml"),
            r#"
models:
  - name: final_report
    meta: {dbt_lineage: {ignore: [dead-end-model]}}
  - name: export
    config:
      meta:
        dbt_lineage:
          ignore: missing-description
  - name: orders
    deprecation_date: 2026-01-01
    versions:
      - v: 1
        deprecation_date: "2025-06-01"
      - v: 2
sources:
  - name: raw
    meta: {dbt_lineage: {ignore: [unused-source]}}
    tables:
      - name: a
      - name: b
        meta: {dbt_lineage: {ignore: [missing-description]}}
"#,
        )
        .unwrap();
        let ignores = load_lint_ignores(dir.path());
        assert_eq!(ignores["final_report"], ["dead-end-model"]);
        assert_eq!(ignores["export"], ["missing-description"]);
        assert_eq!(ignores["raw.a"], ["unused-source"]);
        assert_eq!(ignores["raw.b"], ["unused-source", "missing-description"]);
        let gov = load_governance(dir.path());
        assert_eq!(
            gov["orders"].deprecation_date.as_deref(),
            Some("2026-01-01")
        );
        assert_eq!(gov["orders"].version_deprecations["1"], "2025-06-01");
        assert!(!gov["orders"].version_deprecations.contains_key("2"));
    }
}
