use serde::Serialize;

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use petgraph::stable_graph::NodeIndex;
use petgraph::visit::{EdgeRef, IntoEdgeReferences};
use petgraph::Direction;

use super::governance::Governance;
use super::types::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum LintSeverity {
    Error,
    Warning,
    Info,
}

#[derive(Debug, Clone, Serialize)]
pub struct LintFinding {
    pub rule: &'static str,
    pub severity: LintSeverity,
    pub unique_id: String,
    pub label: String,
    pub message: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct LintReport {
    pub findings: Vec<LintFinding>,
}

impl LintReport {
    pub fn is_clean(&self) -> bool {
        self.findings.is_empty()
    }
    pub fn count_by_severity(&self, sev: LintSeverity) -> usize {
        self.findings.iter().filter(|f| f.severity == sev).count()
    }
}

/// A lint rule: its name (as used by `--disable`/`--enable`), whether it runs
/// by default, and what it checks.
#[derive(Debug, Clone, Copy)]
pub struct Rule {
    pub name: &'static str,
    pub default_on: bool,
    pub summary: &'static str,
}

/// Every rule. Modeling rules (dbt-project-evaluator style) are off by default
/// so existing reports don't get noisier; turn them on with `--enable` or the
/// config file.
pub const RULES: &[Rule] = &[
    Rule {
        name: "unused-source",
        default_on: true,
        summary: "source declared but never read",
    },
    Rule {
        name: "undefined-source",
        default_on: true,
        summary: "ref/source to nothing defined",
    },
    Rule {
        name: "dead-end-model",
        default_on: true,
        summary: "model nothing depends on",
    },
    Rule {
        name: "missing-description",
        default_on: true,
        summary: "model or source without description",
    },
    Rule {
        name: "model-without-source",
        default_on: true,
        summary: "model whose upstream is all unresolved",
    },
    Rule {
        name: "circular-ref",
        default_on: true,
        summary: "cycle in the lineage graph",
    },
    Rule {
        name: "private-ref",
        default_on: true,
        summary: "ref to a private model from outside its group",
    },
    Rule {
        name: "deprecated-ref",
        default_on: true,
        summary: "ref to a model past (or nearing) its deprecation_date",
    },
    Rule {
        name: "hidden-dependency",
        default_on: true,
        summary: "model reads a model, seed or source by name, without ref()/source()",
    },
    Rule {
        name: "source-outside-staging",
        default_on: false,
        summary: "intermediate or mart model reads a source directly",
    },
    Rule {
        name: "staging-on-staging",
        default_on: false,
        summary: "staging model refs another staging model",
    },
    Rule {
        name: "source-and-model-join",
        default_on: false,
        summary: "model reads both a source and a model",
    },
    Rule {
        name: "rejoined-upstream",
        default_on: false,
        summary: "single-use model whose parent its child also reads",
    },
    Rule {
        name: "model-fanout",
        default_on: false,
        summary: "model with more direct child models than max_fanout",
    },
    Rule {
        name: "root-model",
        default_on: false,
        summary: "model with no ref() or source() at all",
    },
    Rule {
        name: "naming-convention",
        default_on: false,
        summary: "model in a layer folder without the layer's prefix",
    },
    Rule {
        name: "public-model-without-contract",
        default_on: false,
        summary: "access: public model without an enforced contract",
    },
];

/// Which rules run, plus rule options.
#[derive(Debug, Clone)]
pub struct LintConfig {
    enabled: BTreeSet<&'static str>,
    /// `model-fanout`: most direct child models allowed.
    pub max_fanout: usize,
    /// `naming-convention`: folder name → required model-name prefix.
    pub layer_prefixes: Vec<(String, String)>,
    /// `deprecated-ref`: deprecation dates before this are past.
    pub today: chrono::NaiveDate,
}

impl Default for LintConfig {
    fn default() -> Self {
        Self {
            enabled: RULES
                .iter()
                .filter(|r| r.default_on)
                .map(|r| r.name)
                .collect(),
            max_fanout: 3,
            layer_prefixes: vec![
                ("staging".into(), "stg_".into()),
                ("intermediate".into(), "int_".into()),
            ],
            today: chrono::Local::now().date_naive(),
        }
    }
}

fn rule_name(name: &str) -> Result<&'static str, String> {
    RULES
        .iter()
        .find(|r| r.name == name)
        .map(|r| r.name)
        .ok_or_else(|| {
            let names: Vec<&str> = RULES.iter().map(|r| r.name).collect();
            format!(
                "unknown lint rule: {name} (available: {})",
                names.join(", ")
            )
        })
}

impl LintConfig {
    /// Default config with the named rules turned off. Errors on an unknown name.
    pub fn with_disabled<S: AsRef<str>>(rules: &[S]) -> Result<Self, String> {
        let mut config = Self::default();
        config.disable(rules)?;
        Ok(config)
    }

    pub fn is_on(&self, rule: &str) -> bool {
        self.enabled.contains(rule)
    }

    /// Turn the named rules off. Blank names are skipped.
    pub fn disable<S: AsRef<str>>(&mut self, rules: &[S]) -> Result<(), String> {
        for r in rules
            .iter()
            .map(|r| r.as_ref().trim())
            .filter(|r| !r.is_empty())
        {
            self.enabled.remove(rule_name(r)?);
        }
        Ok(())
    }

    /// Turn the named rules on (`all` for every rule). Blank names are skipped.
    pub fn enable<S: AsRef<str>>(&mut self, rules: &[S]) -> Result<(), String> {
        for r in rules
            .iter()
            .map(|r| r.as_ref().trim())
            .filter(|r| !r.is_empty())
        {
            if r == "all" {
                self.enabled.extend(RULES.iter().map(|r| r.name));
            } else {
                self.enabled.insert(rule_name(r)?);
            }
        }
        Ok(())
    }
}

/// Run all configured rules over the lineage graph.
pub fn lint(graph: &LineageGraph, config: &LintConfig) -> LintReport {
    let mut report = lint_all(graph, config);
    // Installed packages aren't the project's to fix.
    let packages: std::collections::HashSet<&str> = graph
        .node_indices()
        .map(|i| &graph[i])
        .filter(|n| n.is_package())
        .map(|n| n.unique_id.as_str())
        .collect();
    report
        .findings
        .retain(|f| !packages.contains(f.unique_id.as_str()));
    report
}

/// [`lint`] plus the rules that need schema YAML (governance, deprecation)
/// or the models' SQL (read relative to `root`), minus findings a node's
/// `meta: {dbt_lineage: {ignore: [...]}}` turns off.
pub fn lint_with_yaml(
    graph: &LineageGraph,
    root: &Path,
    gov: &Governance,
    ignores: &BTreeMap<String, Vec<String>>,
    config: &LintConfig,
) -> LintReport {
    let mut report = lint(graph, config);
    if config.is_on("hidden-dependency") {
        report
            .findings
            .extend(hidden_dependency_findings(graph, root));
    }
    if config.is_on("private-ref") {
        report
            .findings
            .extend(super::governance::private_ref_findings(graph, gov));
    }
    if config.is_on("deprecated-ref") {
        report
            .findings
            .extend(deprecated_ref_findings(graph, gov, config.today));
    }
    if config.is_on("public-model-without-contract") {
        for idx in graph.node_indices() {
            let node = &graph[idx];
            if node.node_type != NodeType::Model || node.is_package() {
                continue;
            }
            let Some(g) = gov.get(model_name(&node.label)) else {
                continue;
            };
            if g.access.as_deref() == Some("public") && !g.contract_enforced {
                report.findings.push(finding(
                    "public-model-without-contract",
                    LintSeverity::Warning,
                    node,
                    format!(
                        "Public model '{}' has no enforced contract, so other projects get no guarantee about its columns.",
                        node.label
                    ),
                ));
            }
        }
    }
    report.findings.retain(|f| {
        // Versioned models (`orders.v2`) take their model's ignores.
        let ignored = ignores.get(&f.label).or_else(|| {
            f.unique_id
                .starts_with("model.")
                .then(|| ignores.get(model_name(&f.label)))
                .flatten()
        });
        !ignored.is_some_and(|rules| rules.iter().any(|r| r == f.rule))
    });
    report
        .findings
        .sort_by(|a, b| a.rule.cmp(b.rule).then(a.label.cmp(&b.label)));
    report
}

/// Models that name a model, seed, snapshot or source in their SQL without
/// `ref()` / `source()`, so dbt doesn't know they depend on it: as a table
/// function's argument (`ts_forecast_by('weekly_sales', ...)`, the way DuckDB
/// extensions take a table) or as a hard-coded table (`from main.orders`).
/// dbt may build the model before that input, or not rebuild it after.
pub fn hidden_dependency_findings(graph: &LineageGraph, root: &Path) -> Vec<LintFinding> {
    let by_name = relation_names(graph);
    // Parsing every model's SQL dominates; do it in parallel.
    use rayon::prelude::*;
    let models: Vec<(NodeIndex, &Path)> = graph
        .node_indices()
        .filter_map(|idx| {
            let node = &graph[idx];
            if !matches!(node.node_type, NodeType::Model | NodeType::Snapshot) || node.is_package()
            {
                return None;
            }
            let path = node.file_path.as_deref()?;
            path.extension()
                .is_some_and(|e| e == "sql")
                .then_some((idx, path))
        })
        .collect();
    let functions = crate::parser::packs::for_project(root);
    let scans: Vec<(NodeIndex, crate::parser::table_functions::Scan)> = models
        .into_par_iter()
        .filter_map(|(idx, path)| {
            let sql = std::fs::read_to_string(root.join(path)).ok()?;
            Some((idx, crate::parser::table_functions::scan(&sql, &functions)?))
        })
        .collect();
    scans
        .into_iter()
        .flat_map(|(idx, scan)| model_hidden_dependencies(graph, &by_name, idx, &scan))
        .collect()
}

/// [`hidden_dependency_findings`] for one model whose SQL is `sql` (a draft
/// not yet on disk, say); the model's incoming edges are its refs.
pub fn hidden_dependencies_in(
    graph: &LineageGraph,
    root: &Path,
    idx: NodeIndex,
    sql: &str,
) -> Vec<LintFinding> {
    let functions = crate::parser::packs::for_project(root);
    crate::parser::table_functions::scan(sql, &functions)
        .map(|scan| model_hidden_dependencies(graph, &relation_names(graph), idx, &scan))
        .unwrap_or_default()
}

/// Name as written → node: ref names, `<source>.<table>` and `<table>`.
fn relation_names(graph: &LineageGraph) -> BTreeMap<String, NodeIndex> {
    let mut by_name: BTreeMap<String, NodeIndex> = BTreeMap::new();
    for idx in graph.node_indices() {
        let n = &graph[idx];
        match n.node_type {
            NodeType::Model | NodeType::Seed | NodeType::Snapshot => {
                by_name.entry(n.label.to_lowercase()).or_insert(idx);
            }
            _ => {}
        }
    }
    for idx in graph.node_indices() {
        let n = &graph[idx];
        if n.node_type == NodeType::Source {
            by_name.insert(n.label.to_lowercase(), idx);
            if let Some((_, table)) = n.label.rsplit_once('.') {
                by_name.entry(table.to_lowercase()).or_insert(idx);
            }
        }
    }
    by_name
}

fn model_hidden_dependencies(
    graph: &LineageGraph,
    by_name: &BTreeMap<String, NodeIndex>,
    idx: NodeIndex,
    scan: &crate::parser::table_functions::Scan,
) -> Vec<LintFinding> {
    let node = &graph[idx];
    let mut out = Vec::new();
    let mut reported = BTreeSet::new();
    for m in &scan.mentions {
        let last = m.parts.last().map(String::as_str).unwrap_or_default();
        let qualified = (m.parts.len() >= 2).then(|| m.parts[m.parts.len() - 2..].join("."));
        let Some(&up) = qualified
            .and_then(|q| by_name.get(&q))
            .or_else(|| by_name.get(last))
        else {
            continue;
        };
        if up == idx || graph.contains_edge(up, idx) || !reported.insert(up) {
            continue;
        }
        let upstream = &graph[up];
        let call = match upstream.node_type {
            NodeType::Source => match upstream.label.split_once('.') {
                Some((s, t)) => format!("source('{s}', '{t}')"),
                None => format!("source(..., '{}')", upstream.label),
            },
            _ => format!("ref('{}')", upstream.label),
        };
        let (how, fix) = match &m.function {
            Some(f) if m.implicit => (
                format!("calls {f}(), which reads '{}',", m.parts.join(".")),
                format!("add `-- depends_on: {{{{ {call} }}}}`"),
            ),
            Some(f) => (
                format!("passes '{}' to {f}()", m.parts.join(".")),
                format!(
                    "write '{{{{ {} }}}}' in its place, or add `-- depends_on: {{{{ {call} }}}}`",
                    call.replace('\'', "\"")
                ),
            ),
            None => (
                format!("selects from '{}'", m.parts.join(".")),
                format!("use {{{{ {call} }}}}"),
            ),
        };
        out.push(finding(
            "hidden-dependency",
            LintSeverity::Warning,
            node,
            format!(
                "Model '{}' {how} without {call}: dbt doesn't know it reads {} '{}', so it may build '{}' before it; {fix}.",
                node.label,
                upstream.node_type.label(),
                upstream.label,
                node.label,
            ),
        ));
    }
    out
}

/// Model name of a model node's label: `orders.v2` → `orders`.
pub(crate) fn model_name(label: &str) -> &str {
    match label.rsplit_once(".v") {
        Some((name, _)) if !name.is_empty() => name,
        _ => label,
    }
}

fn deprecated_ref_findings(
    graph: &LineageGraph,
    gov: &Governance,
    today: chrono::NaiveDate,
) -> Vec<LintFinding> {
    let mut out = Vec::new();
    for edge in graph.edge_references() {
        let (up, down) = (&graph[edge.source()], &graph[edge.target()]);
        if edge.weight().edge_type != EdgeType::Ref || down.node_type != NodeType::Model {
            continue;
        }
        let Some(g) = gov.get(model_name(&up.label)) else {
            continue;
        };
        let version = up.label.rsplit_once(".v").map(|(_, v)| v);
        let date = version
            .and_then(|v| g.version_deprecations.get(v))
            .or(g.deprecation_date.as_ref());
        let Some(date) = date else { continue };
        let Some(parsed) = date
            .get(..10)
            .and_then(|d| chrono::NaiveDate::parse_from_str(d, "%Y-%m-%d").ok())
        else {
            continue;
        };
        let (severity, when) = if parsed <= today {
            (LintSeverity::Warning, "was deprecated on")
        } else {
            (LintSeverity::Info, "will be deprecated on")
        };
        out.push(finding(
            "deprecated-ref",
            severity,
            down,
            format!(
                "Model '{}' refs '{}', which {when} {}.",
                down.label,
                up.label,
                &date[..10]
            ),
        ));
    }
    out
}

fn finding(
    rule: &'static str,
    severity: LintSeverity,
    node: &NodeData,
    message: String,
) -> LintFinding {
    LintFinding {
        rule,
        severity,
        unique_id: node.unique_id.clone(),
        label: node.label.clone(),
        message,
    }
}

/// dbt layer of a model, from its folder (`staging`, `intermediate`, `marts`)
/// or, failing that, its name prefix (`stg_`, `int_`, `fct_`/`dim_`).
fn layer(node: &NodeData) -> Option<&'static str> {
    if let Some(path) = &node.file_path {
        for c in path.components().rev().skip(1) {
            match c.as_os_str().to_str() {
                Some("staging") => return Some("staging"),
                Some("intermediate") => return Some("intermediate"),
                Some("marts") => return Some("marts"),
                _ => {}
            }
        }
    }
    let name = node.label.as_str();
    if name.starts_with("stg_") {
        Some("staging")
    } else if name.starts_with("int_") {
        Some("intermediate")
    } else if name.starts_with("fct_") || name.starts_with("dim_") {
        Some("marts")
    } else {
        None
    }
}

fn parents(graph: &LineageGraph, idx: NodeIndex, ty: NodeType) -> Vec<NodeIndex> {
    graph
        .edges_directed(idx, Direction::Incoming)
        .map(|e| e.source())
        .filter(|&u| graph[u].node_type == ty)
        .collect()
}

fn child_models(graph: &LineageGraph, idx: NodeIndex) -> Vec<NodeIndex> {
    let mut out: Vec<NodeIndex> = graph
        .edges_directed(idx, Direction::Outgoing)
        .map(|e| e.target())
        .filter(|&d| graph[d].node_type == NodeType::Model)
        .collect();
    out.sort();
    out.dedup();
    out
}

fn modeling_findings(graph: &LineageGraph, config: &LintConfig, findings: &mut Vec<LintFinding>) {
    for idx in graph.node_indices() {
        let node = &graph[idx];
        if node.node_type != NodeType::Model {
            continue;
        }
        let layer = layer(node);
        let sources = parents(graph, idx, NodeType::Source);
        let models = parents(graph, idx, NodeType::Model);

        if config.is_on("source-outside-staging")
            && matches!(layer, Some("intermediate" | "marts"))
            && !sources.is_empty()
        {
            findings.push(finding(
                "source-outside-staging",
                LintSeverity::Warning,
                node,
                format!(
                    "Model '{}' ({} layer) reads source '{}' directly; read it through a staging model.",
                    node.label,
                    layer.unwrap_or_default(),
                    graph[sources[0]].label
                ),
            ));
        }
        if config.is_on("staging-on-staging") && layer == Some("staging") {
            if let Some(&up) = models
                .iter()
                .find(|&&u| layer_of(graph, u) == Some("staging"))
            {
                findings.push(finding(
                    "staging-on-staging",
                    LintSeverity::Warning,
                    node,
                    format!(
                        "Staging model '{}' refs staging model '{}'; staging models should only read sources.",
                        node.label, graph[up].label
                    ),
                ));
            }
        }
        if config.is_on("source-and-model-join") && !sources.is_empty() && !models.is_empty() {
            findings.push(finding(
                "source-and-model-join",
                LintSeverity::Warning,
                node,
                format!(
                    "Model '{}' reads source '{}' and model '{}'; stage the source first.",
                    node.label, graph[sources[0]].label, graph[models[0]].label
                ),
            ));
        }
        if config.is_on("rejoined-upstream") {
            // node = B: used only by C, and C also reads one of B's parents.
            if let [child] = child_models(graph, idx)[..] {
                let child_parents = parents(graph, child, NodeType::Model);
                if let Some(&shared) = models.iter().find(|u| child_parents.contains(u)) {
                    findings.push(finding(
                        "rejoined-upstream",
                        LintSeverity::Info,
                        node,
                        format!(
                            "Model '{}' is only used by '{}', which also reads its parent '{}' directly; consider folding it into '{}'.",
                            node.label, graph[child].label, graph[shared].label, graph[child].label
                        ),
                    ));
                }
            }
        }
        if config.is_on("model-fanout") {
            let n = child_models(graph, idx).len();
            if n > config.max_fanout {
                findings.push(finding(
                    "model-fanout",
                    LintSeverity::Info,
                    node,
                    format!(
                        "Model '{}' has {n} direct child models (max {}); a shared intermediate model may help.",
                        node.label, config.max_fanout
                    ),
                ));
            }
        }
        if config.is_on("root-model")
            && graph
                .edges_directed(idx, Direction::Incoming)
                .next()
                .is_none()
        {
            findings.push(finding(
                "root-model",
                LintSeverity::Warning,
                node,
                format!(
                    "Model '{}' has no ref() or source(); it likely reads a hard-coded table name.",
                    node.label
                ),
            ));
        }
        if config.is_on("naming-convention") {
            let dirs: Vec<&str> = node
                .file_path
                .iter()
                .flat_map(|p| p.parent().into_iter().flat_map(|d| d.components()))
                .filter_map(|c| c.as_os_str().to_str())
                .collect();
            if let Some((dir, prefix)) = config
                .layer_prefixes
                .iter()
                .find(|(dir, _)| dirs.contains(&dir.as_str()))
            {
                if !node.label.starts_with(prefix.as_str()) {
                    findings.push(finding(
                        "naming-convention",
                        LintSeverity::Info,
                        node,
                        format!(
                            "Model '{}' is in a '{dir}' folder but its name doesn't start with '{prefix}'.",
                            node.label
                        ),
                    ));
                }
            }
        }
    }
}

fn layer_of(graph: &LineageGraph, idx: NodeIndex) -> Option<&'static str> {
    layer(&graph[idx])
}

fn lint_all(graph: &LineageGraph, config: &LintConfig) -> LintReport {
    let mut findings: Vec<LintFinding> = Vec::new();

    // Whole-graph rules.
    if config.is_on("circular-ref") && petgraph::algo::is_cyclic_directed(graph) {
        findings.push(LintFinding {
            rule: "circular-ref",
            severity: LintSeverity::Error,
            unique_id: String::new(),
            label: String::new(),
            message:
                "Lineage graph contains a cycle. Models can't depend (transitively) on themselves."
                    .to_string(),
        });
    }

    for idx in graph.node_indices() {
        let node = &graph[idx];
        let downstream = graph
            .edges_directed(idx, Direction::Outgoing)
            .next()
            .is_some();

        if config.is_on("unused-source") && node.node_type == NodeType::Source && !downstream {
            findings.push(LintFinding {
                rule: "unused-source",
                severity: LintSeverity::Warning,
                unique_id: node.unique_id.clone(),
                label: node.label.clone(),
                message: format!(
                    "Source '{}' is declared but no model references it via source().",
                    node.label
                ),
            });
        }

        if config.is_on("undefined-source") && node.node_type == NodeType::Phantom {
            findings.push(LintFinding {
                rule: "undefined-source",
                severity: LintSeverity::Error,
                unique_id: node.unique_id.clone(),
                label: node.label.clone(),
                message: format!(
                    "Reference '{}' is used but no matching model or source is defined.",
                    node.label
                ),
            });
        }

        if config.is_on("dead-end-model") && node.node_type == NodeType::Model && !downstream {
            findings.push(LintFinding {
                rule: "dead-end-model",
                severity: LintSeverity::Info,
                unique_id: node.unique_id.clone(),
                label: node.label.clone(),
                message: format!(
                    "Model '{}' has no downstream consumers (no models, tests, or exposures depend on it).",
                    node.label
                ),
            });
        }

        if config.is_on("missing-description")
            && (node.node_type == NodeType::Model || node.node_type == NodeType::Source)
            && node.description.as_deref().unwrap_or("").trim().is_empty()
        {
            findings.push(LintFinding {
                rule: "missing-description",
                severity: LintSeverity::Info,
                unique_id: node.unique_id.clone(),
                label: node.label.clone(),
                message: format!(
                    "{} '{}' has no description in its schema YAML.",
                    node.node_type.label(),
                    node.label
                ),
            });
        }

        // model-without-source: a model whose upstream references are all phantoms
        // (unresolved). Usually means a source was forgotten or a ref typo'd.
        if config.is_on("model-without-source") && node.node_type == NodeType::Model {
            let upstream: Vec<_> = graph
                .edges_directed(idx, Direction::Incoming)
                .map(|e| e.source())
                .collect();
            if !upstream.is_empty()
                && upstream
                    .iter()
                    .all(|&u| graph[u].node_type == NodeType::Phantom)
            {
                findings.push(LintFinding {
                    rule: "model-without-source",
                    severity: LintSeverity::Warning,
                    unique_id: node.unique_id.clone(),
                    label: node.label.clone(),
                    message: format!(
                        "Model '{}' has only unresolved upstream references. Likely a missing source declaration or a typo'd ref.",
                        node.label
                    ),
                });
            }
        }
    }

    modeling_findings(graph, config, &mut findings);
    findings.sort_by(|a, b| a.rule.cmp(b.rule).then(a.label.cmp(&b.label)));
    LintReport { findings }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_node(unique_id: &str, label: &str, node_type: NodeType) -> NodeData {
        NodeData {
            unique_id: unique_id.into(),
            label: label.into(),
            node_type,
            file_path: None,
            description: None,
            materialization: None,
            tags: vec![],
            columns: vec![],
        }
    }

    #[test]
    fn test_unused_source_flagged() {
        let mut g = LineageGraph::new();
        g.add_node(make_node(
            "source.raw.orphan",
            "raw.orphan",
            NodeType::Source,
        ));
        let report = lint(&g, &LintConfig::default());
        assert!(report.findings.iter().any(|f| f.rule == "unused-source"));
    }

    #[test]
    fn test_used_source_not_flagged() {
        let mut g = LineageGraph::new();
        let src = g.add_node(make_node("source.raw.x", "raw.x", NodeType::Source));
        let model = g.add_node(make_node("model.stg_x", "stg_x", NodeType::Model));
        g.add_edge(
            src,
            model,
            EdgeData {
                edge_type: EdgeType::Source,
            },
        );
        let report = lint(&g, &LintConfig::default());
        assert!(!report.findings.iter().any(|f| f.rule == "unused-source"));
    }

    #[test]
    fn test_phantom_flagged_as_undefined_source() {
        let mut g = LineageGraph::new();
        g.add_node(make_node("phantom.x", "x", NodeType::Phantom));
        let report = lint(&g, &LintConfig::default());
        assert!(report
            .findings
            .iter()
            .any(|f| f.rule == "undefined-source" && f.severity == LintSeverity::Error));
    }

    #[test]
    fn test_dead_end_model_flagged() {
        let mut g = LineageGraph::new();
        g.add_node(make_node("model.dead", "dead", NodeType::Model));
        let report = lint(&g, &LintConfig::default());
        assert!(report.findings.iter().any(|f| f.rule == "dead-end-model"));
    }

    #[test]
    fn test_missing_description_flagged() {
        let mut g = LineageGraph::new();
        let n = NodeData {
            description: None,
            ..make_node("model.a", "a", NodeType::Model)
        };
        g.add_node(n);
        let report = lint(&g, &LintConfig::default());
        assert!(report
            .findings
            .iter()
            .any(|f| f.rule == "missing-description"));
    }

    #[test]
    fn test_present_description_not_flagged() {
        let mut g = LineageGraph::new();
        let m = NodeData {
            description: Some("does X".into()),
            ..make_node("model.a", "a", NodeType::Model)
        };
        let downstream = g.add_node(make_node("model.b", "b", NodeType::Model));
        let _ = downstream;
        let idx = g.add_node(m);
        g.add_edge(
            idx,
            downstream,
            EdgeData {
                edge_type: EdgeType::Ref,
            },
        );
        let report = lint(&g, &LintConfig::default());
        let missing_for_a = report
            .findings
            .iter()
            .any(|f| f.rule == "missing-description" && f.label == "a");
        assert!(!missing_for_a);
    }

    #[test]
    fn test_model_without_source_flagged_for_all_phantom_upstream() {
        let mut g = LineageGraph::new();
        let phantom = g.add_node(make_node("phantom.x", "x", NodeType::Phantom));
        let model = g.add_node(make_node("model.mart", "mart", NodeType::Model));
        g.add_edge(
            phantom,
            model,
            EdgeData {
                edge_type: EdgeType::Ref,
            },
        );
        let report = lint(&g, &LintConfig::default());
        assert!(report
            .findings
            .iter()
            .any(|f| f.rule == "model-without-source" && f.label == "mart"));
    }

    #[test]
    fn test_model_without_source_not_flagged_when_one_real_source() {
        let mut g = LineageGraph::new();
        let real = g.add_node(make_node("source.raw.x", "raw.x", NodeType::Source));
        let phantom = g.add_node(make_node("phantom.y", "y", NodeType::Phantom));
        let model = g.add_node(make_node("model.mart", "mart", NodeType::Model));
        g.add_edge(
            real,
            model,
            EdgeData {
                edge_type: EdgeType::Source,
            },
        );
        g.add_edge(
            phantom,
            model,
            EdgeData {
                edge_type: EdgeType::Ref,
            },
        );
        let report = lint(&g, &LintConfig::default());
        assert!(!report
            .findings
            .iter()
            .any(|f| f.rule == "model-without-source"));
    }

    #[test]
    fn test_circular_ref_flagged() {
        let mut g = LineageGraph::new();
        let a = g.add_node(make_node("model.a", "a", NodeType::Model));
        let b = g.add_node(make_node("model.b", "b", NodeType::Model));
        g.add_edge(
            a,
            b,
            EdgeData {
                edge_type: EdgeType::Ref,
            },
        );
        g.add_edge(
            b,
            a,
            EdgeData {
                edge_type: EdgeType::Ref,
            },
        );
        let report = lint(&g, &LintConfig::default());
        assert!(report
            .findings
            .iter()
            .any(|f| f.rule == "circular-ref" && f.severity == LintSeverity::Error));
    }

    #[test]
    fn test_disable_rule() {
        let mut g = LineageGraph::new();
        g.add_node(make_node("source.unused", "u", NodeType::Source));
        let config = LintConfig::with_disabled(&["unused-source"]).unwrap();
        let report = lint(&g, &config);
        assert!(!report.findings.iter().any(|f| f.rule == "unused-source"));
    }

    #[test]
    fn test_with_disabled() {
        let config = LintConfig::with_disabled(&["dead-end-model", " private-ref", ""]).unwrap();
        assert!(!config.is_on("dead-end-model"));
        assert!(!config.is_on("private-ref"));
        assert!(config.is_on("unused-source") && config.is_on("missing-description"));
        assert!(!config.is_on("model-fanout"));
        let mut all = LintConfig::default();
        all.enable(&["all"]).unwrap();
        assert!(RULES.iter().all(|r| all.is_on(r.name)));
        let err = LintConfig::with_disabled(&["dead-end"]).unwrap_err();
        assert!(err.contains("unknown lint rule: dead-end"));
    }

    /// Graph of models at `models/<dir>/<name>.sql` (dir may be empty) and
    /// sources, with `(upstream, downstream)` edges.
    fn layered(nodes: &[(&str, &str)], sources: &[&str], edges: &[(&str, &str)]) -> LineageGraph {
        let mut g = LineageGraph::new();
        let mut idx = BTreeMap::new();
        for (dir, name) in nodes {
            let mut n = make_node(&format!("model.{name}"), name, NodeType::Model);
            n.file_path = Some(std::path::PathBuf::from(format!("models/{dir}/{name}.sql")));
            idx.insert(name.to_string(), g.add_node(n));
        }
        for s in sources {
            idx.insert(
                s.to_string(),
                g.add_node(make_node(&format!("source.{s}"), s, NodeType::Source)),
            );
        }
        for (up, down) in edges {
            let edge_type = if sources.contains(up) {
                EdgeType::Source
            } else {
                EdgeType::Ref
            };
            g.add_edge(idx[*up], idx[*down], EdgeData { edge_type });
        }
        g
    }

    fn rules_for(report: &LintReport, rule: &str) -> Vec<String> {
        report
            .findings
            .iter()
            .filter(|f| f.rule == rule)
            .map(|f| f.label.clone())
            .collect()
    }

    fn all_rules() -> LintConfig {
        let mut c = LintConfig::default();
        c.enable(&["all"]).unwrap();
        c
    }

    #[test]
    fn modeling_rules_are_opt_in() {
        let g = layered(
            &[("marts", "orders"), ("", "hardcoded")],
            &["raw.orders"],
            &[("raw.orders", "orders")],
        );
        let default = lint(&g, &LintConfig::default());
        assert!(rules_for(&default, "source-outside-staging").is_empty());
        assert!(rules_for(&default, "root-model").is_empty());
        let all = lint(&g, &all_rules());
        assert_eq!(rules_for(&all, "source-outside-staging"), ["orders"]);
        assert_eq!(rules_for(&all, "root-model"), ["hardcoded"]);
    }

    #[test]
    fn layer_rules() {
        let g = layered(
            &[
                ("staging", "stg_a"),
                ("staging", "stg_b"),
                ("staging", "customers"),
                ("marts", "fct_x"),
            ],
            &["raw.a", "raw.b"],
            &[
                ("raw.a", "stg_a"),
                ("stg_a", "stg_b"),
                ("raw.b", "customers"),
                ("raw.b", "fct_x"),
                ("stg_a", "fct_x"),
            ],
        );
        let r = lint(&g, &all_rules());
        assert_eq!(rules_for(&r, "staging-on-staging"), ["stg_b"]);
        assert_eq!(rules_for(&r, "naming-convention"), ["customers"]);
        assert_eq!(rules_for(&r, "source-and-model-join"), ["fct_x"]);
        assert_eq!(rules_for(&r, "source-outside-staging"), ["fct_x"]);
    }

    #[test]
    fn rejoined_upstream_and_fanout() {
        // a -> b -> c and a -> c: b is only used by c, which reads a anyway.
        let g = layered(
            &[
                ("", "a"),
                ("", "b"),
                ("", "c"),
                ("", "d"),
                ("", "e"),
                ("", "f"),
            ],
            &[],
            &[("a", "b"), ("b", "c"), ("a", "c"), ("a", "d"), ("a", "e")],
        );
        let mut config = all_rules();
        let r = lint(&g, &config);
        assert_eq!(rules_for(&r, "rejoined-upstream"), ["b"]);
        assert_eq!(rules_for(&r, "model-fanout"), ["a"]);
        config.max_fanout = 4;
        assert!(rules_for(&lint(&g, &config), "model-fanout").is_empty());
    }

    #[test]
    fn yaml_rules_and_meta_ignores() {
        use crate::graph::governance::ModelGovernance;
        let g = layered(
            &[
                ("", "old"),
                ("", "user"),
                ("", "soon_user"),
                ("", "soon"),
                ("", "api"),
            ],
            &[],
            &[("old", "user"), ("soon", "soon_user")],
        );
        let mut gov = Governance::new();
        gov.insert(
            "old".into(),
            ModelGovernance {
                deprecation_date: Some("2026-01-01".into()),
                ..Default::default()
            },
        );
        gov.insert(
            "soon".into(),
            ModelGovernance {
                deprecation_date: Some("2027-06-30T00:00:00".into()),
                ..Default::default()
            },
        );
        gov.insert(
            "api".into(),
            ModelGovernance {
                access: Some("public".into()),
                ..Default::default()
            },
        );
        let mut config = all_rules();
        config.today = chrono::NaiveDate::from_ymd_opt(2026, 12, 6).unwrap();
        let none = BTreeMap::new();
        let r = lint_with_yaml(&g, Path::new(""), &gov, &none, &config);
        let deprecated: Vec<_> = r
            .findings
            .iter()
            .filter(|f| f.rule == "deprecated-ref")
            .map(|f| (f.label.as_str(), f.severity))
            .collect();
        assert_eq!(
            deprecated,
            [
                ("soon_user", LintSeverity::Info),
                ("user", LintSeverity::Warning)
            ]
        );
        assert_eq!(rules_for(&r, "public-model-without-contract"), ["api"]);
        assert!(rules_for(&r, "dead-end-model").contains(&"api".to_string()));

        let ignores = BTreeMap::from([(
            "api".to_string(),
            vec![
                "dead-end-model".to_string(),
                "public-model-without-contract".to_string(),
            ],
        )]);
        let r = lint_with_yaml(&g, Path::new(""), &gov, &ignores, &config);
        assert!(r.findings.iter().all(|f| f.label != "api"
            || !matches!(f.rule, "dead-end-model" | "public-model-without-contract")));
        assert!(rules_for(&r, "root-model").contains(&"api".to_string()));
        assert!(rules_for(&r, "dead-end-model").contains(&"user".to_string()));
    }

    #[test]
    fn hidden_dependencies_are_names_without_ref() {
        let tmp = tempfile::tempdir().unwrap();
        let g = layered(
            &[
                ("", "weekly_sales"),
                ("", "declared"),
                ("", "rendered"),
                ("", "hidden"),
                ("", "by_identifier"),
                ("", "hardcoded"),
                ("", "cte"),
            ],
            &["raw.items"],
            &[("weekly_sales", "declared"), ("weekly_sales", "rendered")],
        );
        let models = tmp.path().join("models");
        std::fs::create_dir_all(&models).unwrap();
        // ts_stats_by's input as an identifier needs the pack.
        std::fs::write(
            tmp.path().join("dbt-lineage.yml"),
            "table_functions: {packs: [anofox_forecast]}",
        )
        .unwrap();
        let fc = "select * from ts_forecast_by('weekly_sales', material, week, qty, 'Naive', 4, '1w', MAP{})";
        for (name, sql) in [
            (
                "weekly_sales",
                "select * from {{ source('raw', 'items') }}".to_string(),
            ),
            (
                "declared",
                format!("-- depends_on: {{{{ ref('weekly_sales') }}}}\n{fc}"),
            ),
            (
                "rendered",
                "select * from ts_fill_gaps_by('{{ ref(\"weekly_sales\") }}', a, b, c, '1w')"
                    .into(),
            ),
            ("hidden", fc.to_string()),
            (
                "by_identifier",
                "select * from ts_stats_by(weekly_sales, m, w, q, '1w')".into(),
            ),
            (
                "hardcoded",
                "select * from main.weekly_sales join raw.items using (id)".into(),
            ),
            (
                "cte",
                "with weekly_sales as (select 1 as a) select * from weekly_sales".into(),
            ),
        ] {
            std::fs::write(models.join(format!("{name}.sql")), sql).unwrap();
        }
        let findings = hidden_dependency_findings(&g, tmp.path());
        let got: Vec<(&str, &str)> = findings
            .iter()
            .map(|f| {
                (
                    f.label.as_str(),
                    f.message.split(" without ").next().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            got,
            [
                (
                    "hidden",
                    "Model 'hidden' passes 'weekly_sales' to ts_forecast_by()"
                ),
                (
                    "by_identifier",
                    "Model 'by_identifier' passes 'weekly_sales' to ts_stats_by()"
                ),
                (
                    "hardcoded",
                    "Model 'hardcoded' selects from 'main.weekly_sales'"
                ),
                ("hardcoded", "Model 'hardcoded' selects from 'raw.items'"),
            ]
        );
        assert!(findings[0].message.ends_with(
            "write '{{ ref(\"weekly_sales\") }}' in its place, or add `-- depends_on: {{ ref('weekly_sales') }}`."
        ));
        assert!(findings[3]
            .message
            .contains("use {{ source('raw', 'items') }}"));
        let default = lint_with_yaml(
            &g,
            tmp.path(),
            &Governance::new(),
            &BTreeMap::new(),
            &LintConfig::default(),
        );
        assert_eq!(rules_for(&default, "hidden-dependency").len(), 4);
    }

    #[test]
    fn tables_a_function_reads_by_convention() {
        let tmp = tempfile::tempdir().unwrap();
        let g = layered(
            &[
                ("", "bom_items"),
                ("", "goods_movements"),
                ("", "analogs"),
                ("", "declared"),
            ],
            &[],
            &[("bom_items", "declared"), ("goods_movements", "declared")],
        );
        std::fs::create_dir_all(tmp.path().join("models")).unwrap();
        std::fs::write(
            tmp.path().join("dbt-lineage.yml"),
            "table_functions:\n  functions:\n    - names: [cold_start_analogs]\n      tables: []\n      reads: [bom_items, goods_movements]\n",
        )
        .unwrap();
        let sql = "select * from cold_start_analogs('CP-45', 5)";
        std::fs::write(tmp.path().join("models/analogs.sql"), sql).unwrap();
        std::fs::write(
            tmp.path().join("models/declared.sql"),
            format!("-- depends_on: {{{{ ref('bom_items') }}}}\n{sql}"),
        )
        .unwrap();
        for m in ["bom_items", "goods_movements"] {
            std::fs::write(tmp.path().join(format!("models/{m}.sql")), "select 1 as id").unwrap();
        }
        let findings = hidden_dependency_findings(&g, tmp.path());
        let got: Vec<(&str, &str)> = findings
            .iter()
            .map(|f| (f.label.as_str(), f.message.as_str()))
            .collect();
        assert_eq!(got.len(), 2, "{got:#?}");
        assert!(got.iter().all(|(label, _)| *label == "analogs"));
        assert!(got[0].1.starts_with(
            "Model 'analogs' calls cold_start_analogs(), which reads 'bom_items', without ref('bom_items')"
        ));
        assert!(got[0]
            .1
            .ends_with("add `-- depends_on: {{ ref('bom_items') }}`."));
    }

    #[test]
    fn versioned_labels_resolve_to_model_name() {
        assert_eq!(model_name("orders.v2"), "orders");
        assert_eq!(model_name("orders"), "orders");
    }
}
