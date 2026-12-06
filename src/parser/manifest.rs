use std::collections::HashMap;
use std::path::{Path, PathBuf};

use anyhow::Result;
use petgraph::stable_graph::NodeIndex;
use serde::Deserialize;

use crate::graph::types::*;

/// Top-level manifest.json structure
#[derive(Debug, Deserialize)]
pub struct Manifest {
    /// Nodes keyed by unique_id (models, seeds, snapshots, tests, analyses)
    #[serde(default)]
    pub nodes: HashMap<String, ManifestNode>,
    /// Sources keyed by unique_id
    #[serde(default)]
    pub sources: HashMap<String, ManifestSource>,
    /// Exposures keyed by unique_id
    #[serde(default)]
    pub exposures: HashMap<String, ManifestExposure>,
    /// dbt Semantic Layer semantic_models (1.6+).
    #[serde(default)]
    pub semantic_models: HashMap<String, ManifestSemanticModel>,
    /// dbt Semantic Layer metrics (1.6+).
    #[serde(default)]
    pub metrics: HashMap<String, ManifestMetric>,
    /// dbt Semantic Layer saved queries (1.7+); same shape as metrics.
    #[serde(default)]
    pub saved_queries: HashMap<String, ManifestMetric>,
}

/// A semantic_model node from `manifest.semantic_models.*`.
#[derive(Debug, Deserialize)]
pub struct ManifestSemanticModel {
    pub unique_id: String,
    pub name: String,
    #[serde(default)]
    pub depends_on: DependsOn,
    pub description: Option<String>,
    pub path: Option<String>,
    /// Path relative to the root of the node's package (`path` is relative
    /// to the resource folder, e.g. `staging/x.sql` instead of
    /// `models/staging/x.sql`).
    #[serde(default)]
    pub original_file_path: Option<String>,
    /// The dbt project the node belongs to: the root project or an installed
    /// package. `original_file_path` is relative to that project's root.
    #[serde(default)]
    pub package_name: Option<String>,
}

/// A metric node from `manifest.metrics.*`.
#[derive(Debug, Deserialize)]
pub struct ManifestMetric {
    pub unique_id: String,
    pub name: String,
    #[serde(default)]
    pub depends_on: DependsOn,
    pub description: Option<String>,
    pub path: Option<String>,
    /// Path relative to the project root (`path` is relative to the
    /// resource folder, e.g. `staging/x.sql` instead of `models/staging/x.sql`).
    #[serde(default)]
    pub original_file_path: Option<String>,
}

/// A node entry in the manifest (model, seed, snapshot, test, analysis)
#[derive(Debug, Deserialize)]
pub struct ManifestNode {
    pub unique_id: String,
    pub name: String,
    pub resource_type: String,
    #[serde(default)]
    pub depends_on: DependsOn,
    #[serde(default)]
    pub config: ManifestConfig,
    pub description: Option<String>,
    pub path: Option<String>,
    /// Path relative to the root of the node's package (`path` is relative
    /// to the resource folder, e.g. `staging/x.sql` instead of
    /// `models/staging/x.sql`).
    #[serde(default)]
    pub original_file_path: Option<String>,
    /// The dbt project the node belongs to: the root project or an installed
    /// package. `original_file_path` is relative to that project's root.
    #[serde(default)]
    pub package_name: Option<String>,
    /// Raw Jinja SQL as authored. Present on `dbt compile` output for models,
    /// snapshots, and singular tests. Absent on seeds and sources.
    #[serde(default)]
    pub raw_code: Option<String>,
    /// SQL with macros and refs resolved. Available after `dbt compile`.
    #[serde(default)]
    pub compiled_code: Option<String>,
    /// dbt's recorded checksum of the source file at compile time. Recent dbt
    /// versions emit `{"name": "sha256", "checksum": "<hex>"}`.
    #[serde(default)]
    pub checksum: Option<NodeChecksum>,
    /// Fully qualified relation, e.g. `"db"."schema"."orders"`. Absent for
    /// ephemeral models.
    #[serde(default)]
    pub relation_name: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct NodeChecksum {
    pub name: String,
    pub checksum: String,
}

/// A source entry in the manifest
#[derive(Debug, Deserialize)]
pub struct ManifestSource {
    pub unique_id: String,
    pub name: String,
    pub source_name: String,
    #[serde(default)]
    pub relation_name: Option<String>,
    #[serde(default)]
    pub resource_type: String,
    pub description: Option<String>,
    pub path: Option<String>,
    /// Path relative to the project root (`path` is relative to the
    /// resource folder, e.g. `staging/x.sql` instead of `models/staging/x.sql`).
    #[serde(default)]
    pub original_file_path: Option<String>,
}

/// An exposure entry in the manifest
#[derive(Debug, Deserialize)]
pub struct ManifestExposure {
    pub unique_id: String,
    pub name: String,
    #[serde(default)]
    pub depends_on: DependsOn,
    pub description: Option<String>,
}

/// depends_on section with a list of node unique_ids
#[derive(Debug, Default, Deserialize)]
pub struct DependsOn {
    #[serde(default)]
    pub nodes: Vec<String>,
}

/// Config section for nodes
#[derive(Debug, Default, Deserialize)]
pub struct ManifestConfig {
    pub materialized: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
}

/// Map a manifest resource_type string to our NodeType enum
fn resource_type_to_node_type(resource_type: &str) -> NodeType {
    match resource_type {
        "model" => NodeType::Model,
        "source" => NodeType::Source,
        "seed" => NodeType::Seed,
        "snapshot" => NodeType::Snapshot,
        "test" => NodeType::Test,
        "analysis" => NodeType::Model,
        "exposure" => NodeType::Exposure,
        _ => NodeType::Model,
    }
}

/// Simplify a dbt manifest unique_id (e.g. "model.my_project.stg_orders") to
/// the short form used in this tool's graph (e.g. "model.stg_orders").
/// For sources: "source.my_project.raw.orders" -> "source.raw.orders"
fn simplify_unique_id(unique_id: &str, resource_type: &str) -> String {
    let parts: Vec<&str> = unique_id.split('.').collect();
    match resource_type {
        "source" => {
            // source.project.source_name.table_name -> source.source_name.table_name
            if parts.len() >= 4 {
                format!("{}.{}.{}", parts[0], parts[2], parts[3])
            } else {
                unique_id.to_string()
            }
        }
        // Versioned model: model.project.name.v2 -> model.name.v2
        "model" if parts.len() >= 4 => format!("{}.{}", parts[0], parts[2..].join(".")),
        _ => {
            // model.project.name -> model.name
            if parts.len() >= 3 {
                format!("{}.{}", parts[0], parts[parts.len() - 1])
            } else {
                unique_id.to_string()
            }
        }
    }
}

/// Compiled SQL from a `manifest.json` written by `dbt compile` / `dbt run`,
/// for column lineage of models whose SQL Jinja generates.
#[derive(Debug, Default, Clone)]
pub struct CompiledSql {
    /// Node id (`model.x`) → compiled SQL, only for models whose source file
    /// still matches the checksum dbt recorded.
    pub sql: HashMap<String, String>,
    /// Normalized relation name (`db.schema.orders`) → node id.
    pub relations: HashMap<String, String>,
}

/// Lowercase a relation name and drop identifier quoting:
/// `"DB"."Schema"."Orders"` → `db.schema.orders`.
pub fn normalize_relation(name: &str) -> String {
    name.chars()
        .filter(|c| !matches!(c, '"' | '`' | '[' | ']'))
        .collect::<String>()
        .trim()
        .to_lowercase()
}

/// Root directory per dbt project name: `project_dir` for its own project,
/// `dbt_packages/<dir>` for each installed package.
fn package_roots(project_dir: &Path) -> HashMap<String, PathBuf> {
    let mut roots = HashMap::new();
    if let Ok(entries) = std::fs::read_dir(project_dir.join("dbt_packages")) {
        for e in entries.filter_map(Result::ok) {
            if let Ok(p) = super::project::DbtProject::load(&e.path()) {
                roots.insert(p.name, e.path());
            }
        }
    }
    if let Ok(p) = super::project::DbtProject::load(project_dir) {
        roots.insert(p.name, project_dir.to_path_buf());
    }
    roots
}

/// Load compiled SQL from `manifest_path`, verifying each model's file
/// against dbt's recorded checksum so an outdated manifest never stands in
/// for changed code. A file is looked up in its package's directory
/// (`project_dir` or `project_dir/dbt_packages/<package>`), since dbt records
/// paths relative to the package root. `None` without any usable compiled SQL.
pub fn load_compiled_sql(manifest_path: &Path, project_dir: &Path) -> Option<CompiledSql> {
    let content = std::fs::read_to_string(manifest_path).ok()?;
    let manifest: Manifest = serde_json::from_str(&content).ok()?;
    let roots = package_roots(project_dir);
    let mut compiled = CompiledSql::default();
    for (uid, node) in &manifest.nodes {
        let id = simplify_unique_id(uid, &node.resource_type);
        if let Some(rel) = &node.relation_name {
            compiled
                .relations
                .insert(normalize_relation(rel), id.clone());
        }
        if !matches!(node.resource_type.as_str(), "model" | "snapshot") {
            continue;
        }
        let (Some(sql), Some(file), Some(sum)) = (
            &node.compiled_code,
            &node.original_file_path,
            &node.checksum,
        ) else {
            continue;
        };
        let root = node
            .package_name
            .as_ref()
            .and_then(|p| roots.get(p))
            .map_or(project_dir, PathBuf::as_path);
        let unchanged = sum.name == "sha256"
            && std::fs::read(root.join(file)).is_ok_and(|bytes| {
                super::manifest_check::dbt_checksum_matches(&bytes, &sum.checksum)
            });
        if unchanged && !sql.trim().is_empty() {
            compiled.sql.insert(id, sql.clone());
        }
    }
    for (uid, source) in &manifest.sources {
        if let Some(rel) = &source.relation_name {
            compiled
                .relations
                .insert(normalize_relation(rel), simplify_unique_id(uid, "source"));
        }
    }
    (!compiled.sql.is_empty()).then_some(compiled)
}

/// Columns per node id (lowercase) from a `catalog.json` written by
/// `dbt docs generate`: the warehouse's actual columns, including those YAML
/// doesn't declare. `None` when the file is missing or unreadable.
pub fn load_catalog_columns(path: &Path) -> Option<HashMap<String, Vec<String>>> {
    #[derive(Deserialize)]
    struct Catalog {
        #[serde(default)]
        nodes: HashMap<String, CatalogEntry>,
        #[serde(default)]
        sources: HashMap<String, CatalogEntry>,
    }
    #[derive(Deserialize)]
    struct CatalogEntry {
        #[serde(default)]
        columns: HashMap<String, CatalogColumn>,
    }
    #[derive(Deserialize)]
    struct CatalogColumn {
        #[serde(default)]
        index: usize,
        name: String,
    }
    let catalog: Catalog = serde_json::from_str(&std::fs::read_to_string(path).ok()?).ok()?;
    let mut out = HashMap::new();
    let entries = catalog
        .nodes
        .into_iter()
        .map(|(uid, e)| {
            let kind = uid.split('.').next().unwrap_or("model").to_string();
            (simplify_unique_id(&uid, &kind), e)
        })
        .chain(
            catalog
                .sources
                .into_iter()
                .map(|(uid, e)| (simplify_unique_id(&uid, "source"), e)),
        );
    for (id, entry) in entries {
        let mut cols: Vec<CatalogColumn> = entry.columns.into_values().collect();
        cols.sort_by_key(|c| c.index);
        out.insert(
            id,
            cols.into_iter().map(|c| c.name.to_lowercase()).collect(),
        );
    }
    Some(out)
}

/// Build a LineageGraph from a parsed manifest.json file.
/// Build a map from simplified unique_id → SQL content extracted from the manifest.
/// Prefers `raw_code` (closer to what a developer would read) over `compiled_code`.
/// Returns an empty map if no nodes carry SQL.
pub fn build_sql_map_from_manifest(
    manifest_path: &Path,
) -> Result<std::collections::HashMap<String, String>> {
    let content = std::fs::read_to_string(manifest_path).map_err(|e| {
        crate::error::DbtLineageError::FileReadError {
            path: manifest_path.to_path_buf(),
            source: e,
        }
    })?;
    let manifest: Manifest = serde_json::from_str(&content).map_err(|e| {
        crate::error::DbtLineageError::ArtifactParseError {
            path: manifest_path.to_path_buf(),
            source: e,
        }
    })?;
    Ok(build_sql_map_from_parsed(&manifest))
}

/// Same as `build_sql_map_from_manifest` but takes a parsed manifest.
pub fn build_sql_map_from_parsed(manifest: &Manifest) -> std::collections::HashMap<String, String> {
    let mut out: std::collections::HashMap<String, String> = std::collections::HashMap::new();
    for (orig_id, node) in &manifest.nodes {
        if let Some(sql) = node.raw_code.as_ref().or(node.compiled_code.as_ref()) {
            let simple_id = simplify_unique_id(orig_id, &node.resource_type);
            out.insert(simple_id, sql.clone());
        }
    }
    out
}

pub fn build_graph_from_manifest(manifest_path: &Path) -> Result<LineageGraph> {
    let content = std::fs::read_to_string(manifest_path).map_err(|e| {
        crate::error::DbtLineageError::FileReadError {
            path: manifest_path.to_path_buf(),
            source: e,
        }
    })?;

    let manifest: Manifest = serde_json::from_str(&content).map_err(|e| {
        crate::error::DbtLineageError::ArtifactParseError {
            path: manifest_path.to_path_buf(),
            source: e,
        }
    })?;

    build_graph_from_parsed_manifest(&manifest)
}

/// Build a LineageGraph from an already-parsed Manifest struct.
/// This is separated for testability and reuse by the diff feature.
pub fn build_graph_from_parsed_manifest(manifest: &Manifest) -> Result<LineageGraph> {
    let mut graph = LineageGraph::new();
    // Map from original manifest unique_id to graph NodeIndex
    let mut node_map: HashMap<String, NodeIndex> = HashMap::new();

    // 1. Add source nodes
    add_source_nodes(&mut graph, &mut node_map, &manifest.sources);

    // 2. Add regular nodes (models, seeds, snapshots, tests, analyses)
    add_regular_nodes(&mut graph, &mut node_map, &manifest.nodes);

    // 3. Add exposure nodes
    add_exposure_nodes(&mut graph, &mut node_map, &manifest.exposures);

    // 4. Add semantic_model + metric nodes (dbt 1.6+ Semantic Layer).
    add_semantic_nodes(&mut graph, &mut node_map, &manifest.semantic_models);
    add_metric_nodes(
        &mut graph,
        &mut node_map,
        &manifest.metrics,
        NodeType::Metric,
    );
    add_metric_nodes(
        &mut graph,
        &mut node_map,
        &manifest.saved_queries,
        NodeType::SavedQuery,
    );

    // 5. Add edges from depends_on for regular nodes
    add_node_edges(&mut graph, &node_map, &manifest.nodes);

    // 6. Add edges from depends_on for exposures
    add_exposure_edges(&mut graph, &node_map, &manifest.exposures);

    // 7. Add edges from depends_on for semantic_models and metrics.
    add_semantic_edges(&mut graph, &node_map, &manifest.semantic_models);
    add_metric_edges(&mut graph, &node_map, &manifest.metrics);
    add_metric_edges(&mut graph, &node_map, &manifest.saved_queries);

    Ok(graph)
}

fn add_semantic_nodes(
    graph: &mut LineageGraph,
    node_map: &mut HashMap<String, NodeIndex>,
    semantic: &HashMap<String, ManifestSemanticModel>,
) {
    for (orig_id, sm) in semantic {
        let simple_id = format!("semantic_model.{}", sm.name);
        let idx = graph.add_node(NodeData {
            unique_id: simple_id.clone(),
            label: sm.name.clone(),
            node_type: NodeType::SemanticModel,
            file_path: sm
                .original_file_path
                .as_ref()
                .or(sm.path.as_ref())
                .map(|p| p.into()),
            description: non_empty_string(&sm.description),
            materialization: None,
            tags: vec![],
            columns: vec![],
        });
        node_map.insert(orig_id.clone(), idx);
        node_map.entry(simple_id).or_insert(idx);
    }
}

fn add_metric_nodes(
    graph: &mut LineageGraph,
    node_map: &mut HashMap<String, NodeIndex>,
    metrics: &HashMap<String, ManifestMetric>,
    node_type: NodeType,
) {
    for (orig_id, m) in metrics {
        let simple_id = format!("{}.{}", node_type.label(), m.name);
        let idx = graph.add_node(NodeData {
            unique_id: simple_id.clone(),
            label: m.name.clone(),
            node_type,
            file_path: m
                .original_file_path
                .as_ref()
                .or(m.path.as_ref())
                .map(|p| p.into()),
            description: non_empty_string(&m.description),
            materialization: None,
            tags: vec![],
            columns: vec![],
        });
        node_map.insert(orig_id.clone(), idx);
        node_map.entry(simple_id).or_insert(idx);
    }
}

fn add_semantic_edges(
    graph: &mut LineageGraph,
    node_map: &HashMap<String, NodeIndex>,
    semantic: &HashMap<String, ManifestSemanticModel>,
) {
    for (orig_id, sm) in semantic {
        let Some(&current_idx) = node_map.get(orig_id) else {
            continue;
        };
        for dep_orig_id in &sm.depends_on.nodes {
            if let Some(&dep_idx) = node_map.get(dep_orig_id) {
                graph.add_edge(
                    dep_idx,
                    current_idx,
                    EdgeData {
                        edge_type: EdgeType::Ref,
                    },
                );
            }
        }
    }
}

fn add_metric_edges(
    graph: &mut LineageGraph,
    node_map: &HashMap<String, NodeIndex>,
    metrics: &HashMap<String, ManifestMetric>,
) {
    for (orig_id, m) in metrics {
        let Some(&current_idx) = node_map.get(orig_id) else {
            continue;
        };
        for dep_orig_id in &m.depends_on.nodes {
            if let Some(&dep_idx) = node_map.get(dep_orig_id) {
                graph.add_edge(
                    dep_idx,
                    current_idx,
                    EdgeData {
                        edge_type: EdgeType::Ref,
                    },
                );
            }
        }
    }
}

fn add_source_nodes(
    graph: &mut LineageGraph,
    node_map: &mut HashMap<String, NodeIndex>,
    sources: &HashMap<String, ManifestSource>,
) {
    for (orig_id, source) in sources {
        let simple_id = simplify_unique_id(orig_id, "source");
        let label = format!("{}.{}", source.source_name, source.name);

        let idx = graph.add_node(NodeData {
            unique_id: simple_id.clone(),
            label,
            node_type: NodeType::Source,
            file_path: source
                .original_file_path
                .as_ref()
                .or(source.path.as_ref())
                .map(|p| p.into()),
            description: non_empty_string(&source.description),
            materialization: None,
            tags: vec![],
            columns: vec![],
        });
        node_map.insert(orig_id.clone(), idx);
        // Also index by simplified id for edge resolution
        node_map.insert(simple_id, idx);
    }
}

fn add_regular_nodes(
    graph: &mut LineageGraph,
    node_map: &mut HashMap<String, NodeIndex>,
    nodes: &HashMap<String, ManifestNode>,
) {
    for (orig_id, node) in nodes {
        // Hooks (`on-run-start` / `on-run-end`, resource type `operation`)
        // are not part of the DAG dbt builds.
        if node.resource_type == "operation" {
            continue;
        }
        let node_type = resource_type_to_node_type(&node.resource_type);
        let simple_id = simplify_unique_id(orig_id, &node.resource_type);

        // Versioned models: label `name.v2`, dbt's selector syntax.
        let label = match (node.resource_type.as_str(), simple_id.split_once('.')) {
            ("model", Some((_, rest))) if rest != node.name => rest.to_string(),
            _ => node.name.clone(),
        };
        let idx = graph.add_node(NodeData {
            unique_id: simple_id.clone(),
            label,
            node_type,
            file_path: node
                .original_file_path
                .as_ref()
                .or(node.path.as_ref())
                .map(|p| p.into()),
            description: non_empty_string(&node.description),
            materialization: node.config.materialized.clone(),
            tags: node.config.tags.clone(),
            columns: vec![],
        });
        node_map.insert(orig_id.clone(), idx);
        node_map.insert(simple_id, idx);
    }
}

fn add_exposure_nodes(
    graph: &mut LineageGraph,
    node_map: &mut HashMap<String, NodeIndex>,
    exposures: &HashMap<String, ManifestExposure>,
) {
    for (orig_id, exposure) in exposures {
        let simple_id = simplify_unique_id(orig_id, "exposure");

        let idx = graph.add_node(NodeData {
            unique_id: simple_id.clone(),
            label: exposure.name.clone(),
            node_type: NodeType::Exposure,
            file_path: None,
            description: non_empty_string(&exposure.description),
            materialization: None,
            tags: vec![],
            columns: vec![],
        });
        node_map.insert(orig_id.clone(), idx);
        node_map.insert(simple_id, idx);
    }
}

fn add_node_edges(
    graph: &mut LineageGraph,
    node_map: &HashMap<String, NodeIndex>,
    nodes: &HashMap<String, ManifestNode>,
) {
    for (orig_id, node) in nodes {
        let current_idx = match node_map.get(orig_id) {
            Some(&idx) => idx,
            None => continue,
        };

        for dep_id in &node.depends_on.nodes {
            if let Some(&dep_idx) = node_map.get(dep_id) {
                let edge_type = infer_edge_type(dep_id);
                graph.add_edge(dep_idx, current_idx, EdgeData { edge_type });
            }
        }
    }
}

fn add_exposure_edges(
    graph: &mut LineageGraph,
    node_map: &HashMap<String, NodeIndex>,
    exposures: &HashMap<String, ManifestExposure>,
) {
    for (orig_id, exposure) in exposures {
        let current_idx = match node_map.get(orig_id) {
            Some(&idx) => idx,
            None => continue,
        };

        for dep_id in &exposure.depends_on.nodes {
            if let Some(&dep_idx) = node_map.get(dep_id) {
                graph.add_edge(
                    dep_idx,
                    current_idx,
                    EdgeData {
                        edge_type: EdgeType::Exposure,
                    },
                );
            }
        }
    }
}

/// Infer the edge type from a dependency unique_id
fn infer_edge_type(dep_unique_id: &str) -> EdgeType {
    if dep_unique_id.starts_with("source.") {
        EdgeType::Source
    } else if dep_unique_id.starts_with("test.") {
        EdgeType::Test
    } else {
        EdgeType::Ref
    }
}

/// Return None for empty or whitespace-only strings
fn non_empty_string(s: &Option<String>) -> Option<String> {
    s.as_ref().filter(|v| !v.trim().is_empty()).cloned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hooks_are_not_models() {
        let manifest: Manifest = serde_json::from_value(serde_json::json!({
            "nodes": {
                "model.p.a": {"unique_id": "model.p.a", "name": "a", "resource_type": "model"},
                "operation.p.p-on-run-start-0": {"unique_id": "operation.p.p-on-run-start-0",
                    "name": "p-on-run-start-0", "resource_type": "operation"}
            },
            "sources": {}
        }))
        .unwrap();
        let graph = build_graph_from_parsed_manifest(&manifest).unwrap();
        let ids: Vec<_> = graph
            .node_indices()
            .map(|i| graph[i].unique_id.clone())
            .collect();
        assert_eq!(ids, ["model.a"]);
    }

    #[test]
    fn semantic_layer_down_to_saved_queries() {
        let manifest: Manifest = serde_json::from_value(serde_json::json!({
            "nodes": {
                "model.p.orders": {"unique_id": "model.p.orders", "name": "orders", "resource_type": "model"}
            },
            "semantic_models": {
                "semantic_model.p.orders_sm": {"unique_id": "semantic_model.p.orders_sm", "name": "orders_sm",
                    "depends_on": {"nodes": ["model.p.orders"]}}
            },
            "metrics": {
                "metric.p.revenue": {"unique_id": "metric.p.revenue", "name": "revenue",
                    "depends_on": {"nodes": ["semantic_model.p.orders_sm"]}}
            },
            "saved_queries": {
                "saved_query.p.weekly": {"unique_id": "saved_query.p.weekly", "name": "weekly",
                    "depends_on": {"nodes": ["metric.p.revenue"]}}
            }
        }))
        .unwrap();
        let g = build_graph_from_parsed_manifest(&manifest).unwrap();
        let find = |id: &str| g.node_indices().find(|&i| g[i].unique_id == id).unwrap();
        let sq = find("saved_query.weekly");
        assert_eq!(g[sq].node_type, NodeType::SavedQuery);
        assert!(g.contains_edge(find("metric.revenue"), sq));
        assert!(g.contains_edge(find("model.orders"), find("semantic_model.orders_sm")));
    }

    #[test]
    fn load_catalog_columns_orders_by_index() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("catalog.json");
        std::fs::write(
            &path,
            r#"{"nodes": {"model.p.orders": {"columns": {
                    "B": {"index": 2, "name": "B"}, "A": {"index": 1, "name": "A"}}}},
                "sources": {"source.p.raw.users": {"columns": {
                    "_fivetran_synced": {"index": 1, "name": "_fivetran_synced"}}}}}"#,
        )
        .unwrap();
        let cols = load_catalog_columns(&path).unwrap();
        assert_eq!(cols["model.orders"], vec!["a", "b"]);
        assert_eq!(cols["source.raw.users"], vec!["_fivetran_synced"]);
        assert!(load_catalog_columns(&tmp.path().join("missing.json")).is_none());
    }

    #[test]
    fn load_compiled_sql_skips_changed_files() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        std::fs::create_dir_all(root.join("models")).unwrap();
        std::fs::write(root.join("models/a.sql"), "select 1 as x").unwrap();
        std::fs::write(root.join("models/b.sql"), "select 2 as y -- edited").unwrap();
        let sum = |text: &str| crate::parser::manifest_check::sha256_for_test(text.as_bytes());
        let manifest = serde_json::json!({
            "nodes": {
                "model.p.a": {"unique_id": "model.p.a", "name": "a", "resource_type": "model",
                    "original_file_path": "models/a.sql", "compiled_code": "select 1 as x",
                    "relation_name": "\"db\".\"main\".\"a\"",
                    "checksum": {"name": "sha256", "checksum": sum("select 1 as x")}},
                "model.p.b": {"unique_id": "model.p.b", "name": "b", "resource_type": "model",
                    "original_file_path": "models/b.sql", "compiled_code": "select 2 as y",
                    "checksum": {"name": "sha256", "checksum": sum("select 2 as y")}}
            },
            "sources": {}
        });
        let path = root.join("manifest.json");
        std::fs::write(&path, manifest.to_string()).unwrap();
        let compiled = load_compiled_sql(&path, root).unwrap();
        assert!(compiled.sql.contains_key("model.a"));
        assert!(
            !compiled.sql.contains_key("model.b"),
            "b changed since compile"
        );
        assert_eq!(
            compiled.relations.get("db.main.a").map(String::as_str),
            Some("model.a")
        );
    }

    #[test]
    fn load_compiled_sql_checks_package_files_in_their_package() {
        // dbt records a package model's path relative to the package root.
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let write = |rel: &str, text: &str| {
            let p = root.join(rel);
            std::fs::create_dir_all(p.parent().unwrap()).unwrap();
            std::fs::write(p, text).unwrap();
        };
        write("dbt_project.yml", "name: proj\n");
        write("models/a.sql", "select 1 as x");
        write("dbt_packages/pkg_dir/dbt_project.yml", "name: pkg\n");
        write("dbt_packages/pkg_dir/models/a.sql", "select 2 as y");
        let sum = |text: &str| crate::parser::manifest_check::sha256_for_test(text.as_bytes());
        let manifest = serde_json::json!({
            "nodes": {
                "model.proj.a": {"unique_id": "model.proj.a", "name": "a",
                    "resource_type": "model", "package_name": "proj",
                    "original_file_path": "models/a.sql", "compiled_code": "select 1 as x",
                    "checksum": {"name": "sha256", "checksum": sum("select 1 as x")}},
                "model.pkg.b": {"unique_id": "model.pkg.b", "name": "b",
                    "resource_type": "model", "package_name": "pkg",
                    "original_file_path": "models/a.sql", "compiled_code": "select 2 as y",
                    "checksum": {"name": "sha256", "checksum": sum("select 2 as y")}}
            },
            "sources": {}
        });
        let path = root.join("manifest.json");
        std::fs::write(&path, manifest.to_string()).unwrap();
        let compiled = load_compiled_sql(&path, root).unwrap();
        assert!(compiled.sql.contains_key("model.a"));
        assert!(
            compiled.sql.contains_key("model.b"),
            "found under dbt_packages"
        );
    }

    #[test]
    fn file_path_prefers_original_file_path() {
        let manifest: Manifest = serde_json::from_str(
            r#"{
                "nodes": {
                    "model.p.stg": {
                        "unique_id": "model.p.stg", "resource_type": "model", "name": "stg",
                        "path": "staging/stg.sql",
                        "original_file_path": "models/staging/stg.sql",
                        "depends_on": {"nodes": []}
                    },
                    "model.p.old": {
                        "unique_id": "model.p.old", "resource_type": "model", "name": "old",
                        "path": "old.sql",
                        "depends_on": {"nodes": []}
                    }
                },
                "sources": {}
            }"#,
        )
        .unwrap();
        let g = build_graph_from_parsed_manifest(&manifest).unwrap();
        let path_of = |label: &str| {
            g.node_indices()
                .find(|&i| g[i].label == label)
                .and_then(|i| g[i].file_path.clone())
                .unwrap()
        };
        assert_eq!(
            path_of("stg"),
            std::path::PathBuf::from("models/staging/stg.sql")
        );
        // Older manifests without original_file_path keep using `path`.
        assert_eq!(path_of("old"), std::path::PathBuf::from("old.sql"));
    }
    use std::fs;

    #[test]
    fn test_resource_type_to_node_type() {
        assert_eq!(resource_type_to_node_type("model"), NodeType::Model);
        assert_eq!(resource_type_to_node_type("source"), NodeType::Source);
        assert_eq!(resource_type_to_node_type("seed"), NodeType::Seed);
        assert_eq!(resource_type_to_node_type("snapshot"), NodeType::Snapshot);
        assert_eq!(resource_type_to_node_type("test"), NodeType::Test);
        assert_eq!(resource_type_to_node_type("analysis"), NodeType::Model);
        assert_eq!(resource_type_to_node_type("exposure"), NodeType::Exposure);
        assert_eq!(resource_type_to_node_type("unknown"), NodeType::Model);
    }

    #[test]
    fn test_simplify_unique_id_model() {
        assert_eq!(
            simplify_unique_id("model.my_project.stg_orders", "model"),
            "model.stg_orders"
        );
    }

    #[test]
    fn test_simplify_unique_id_source() {
        assert_eq!(
            simplify_unique_id("source.my_project.raw.orders", "source"),
            "source.raw.orders"
        );
    }

    #[test]
    fn test_simplify_unique_id_short() {
        assert_eq!(
            simplify_unique_id("model.stg_orders", "model"),
            "model.stg_orders"
        );
    }

    #[test]
    fn test_simplify_unique_id_source_short() {
        assert_eq!(
            simplify_unique_id("source.raw.orders", "source"),
            "source.raw.orders"
        );
    }

    #[test]
    fn test_infer_edge_type() {
        assert_eq!(
            infer_edge_type("source.my_project.raw.orders"),
            EdgeType::Source
        );
        assert_eq!(
            infer_edge_type("model.my_project.stg_orders"),
            EdgeType::Ref
        );
        assert_eq!(infer_edge_type("test.my_project.some_test"), EdgeType::Test);
        assert_eq!(infer_edge_type("seed.my_project.countries"), EdgeType::Ref);
    }

    #[test]
    fn test_non_empty_string() {
        assert_eq!(non_empty_string(&None), None);
        assert_eq!(non_empty_string(&Some("".to_string())), None);
        assert_eq!(non_empty_string(&Some("  ".to_string())), None);
        assert_eq!(
            non_empty_string(&Some("hello".to_string())),
            Some("hello".to_string())
        );
    }

    #[test]
    fn test_build_graph_from_minimal_manifest() {
        let manifest = Manifest {
            nodes: HashMap::from([(
                "model.proj.stg_orders".to_string(),
                ManifestNode {
                    unique_id: "model.proj.stg_orders".to_string(),
                    name: "stg_orders".to_string(),
                    resource_type: "model".to_string(),
                    depends_on: DependsOn {
                        nodes: vec!["source.proj.raw.orders".to_string()],
                    },
                    config: ManifestConfig {
                        materialized: Some("view".to_string()),
                        tags: vec!["staging".to_string()],
                    },
                    description: Some("Staged orders".to_string()),
                    path: Some("models/staging/stg_orders.sql".to_string()),
                    original_file_path: None,
                    package_name: None,
                    raw_code: None,
                    compiled_code: None,
                    checksum: None,
                    relation_name: None,
                },
            )]),
            sources: HashMap::from([(
                "source.proj.raw.orders".to_string(),
                ManifestSource {
                    unique_id: "source.proj.raw.orders".to_string(),
                    name: "orders".to_string(),
                    source_name: "raw".to_string(),
                    relation_name: None,
                    resource_type: "source".to_string(),
                    description: Some("Raw orders table".to_string()),
                    path: Some("models/staging/schema.yml".to_string()),
                    original_file_path: None,
                },
            )]),
            exposures: HashMap::new(),
            semantic_models: HashMap::new(),
            metrics: HashMap::new(),
            saved_queries: HashMap::new(),
        };

        let graph = build_graph_from_parsed_manifest(&manifest).unwrap();

        assert_eq!(graph.node_count(), 2);
        assert_eq!(graph.edge_count(), 1);

        // Find the model node
        let model = graph
            .node_indices()
            .find(|&i| graph[i].node_type == NodeType::Model)
            .expect("Should have a model node");
        assert_eq!(graph[model].label, "stg_orders");
        assert_eq!(graph[model].unique_id, "model.stg_orders");
        assert_eq!(graph[model].materialization.as_deref(), Some("view"));
        assert_eq!(graph[model].tags, vec!["staging"]);
        assert_eq!(graph[model].description.as_deref(), Some("Staged orders"));

        // Find the source node
        let source = graph
            .node_indices()
            .find(|&i| graph[i].node_type == NodeType::Source)
            .expect("Should have a source node");
        assert_eq!(graph[source].label, "raw.orders");
        assert_eq!(graph[source].unique_id, "source.raw.orders");
    }

    #[test]
    fn test_build_graph_with_exposures() {
        let manifest = Manifest {
            nodes: HashMap::from([(
                "model.proj.orders".to_string(),
                ManifestNode {
                    unique_id: "model.proj.orders".to_string(),
                    name: "orders".to_string(),
                    resource_type: "model".to_string(),
                    depends_on: DependsOn::default(),
                    config: ManifestConfig::default(),
                    description: None,
                    path: None,
                    original_file_path: None,
                    package_name: None,
                    raw_code: None,
                    compiled_code: None,
                    checksum: None,
                    relation_name: None,
                },
            )]),
            sources: HashMap::new(),
            exposures: HashMap::from([(
                "exposure.proj.weekly_report".to_string(),
                ManifestExposure {
                    unique_id: "exposure.proj.weekly_report".to_string(),
                    name: "weekly_report".to_string(),
                    depends_on: DependsOn {
                        nodes: vec!["model.proj.orders".to_string()],
                    },
                    description: Some("Weekly dashboard".to_string()),
                },
            )]),
            semantic_models: HashMap::new(),
            metrics: HashMap::new(),
            saved_queries: HashMap::new(),
        };

        let graph = build_graph_from_parsed_manifest(&manifest).unwrap();
        assert_eq!(graph.node_count(), 2);
        assert_eq!(graph.edge_count(), 1);

        let exposure = graph
            .node_indices()
            .find(|&i| graph[i].node_type == NodeType::Exposure)
            .expect("Should have an exposure node");
        assert_eq!(graph[exposure].label, "weekly_report");
        assert_eq!(
            graph[exposure].description.as_deref(),
            Some("Weekly dashboard")
        );
    }

    #[test]
    fn test_build_graph_with_seeds_and_snapshots() {
        let manifest = Manifest {
            nodes: HashMap::from([
                (
                    "seed.proj.countries".to_string(),
                    ManifestNode {
                        unique_id: "seed.proj.countries".to_string(),
                        name: "countries".to_string(),
                        resource_type: "seed".to_string(),
                        depends_on: DependsOn::default(),
                        config: ManifestConfig::default(),
                        description: None,
                        path: Some("seeds/countries.csv".to_string()),
                        original_file_path: None,
                        package_name: None,
                        raw_code: None,
                        compiled_code: None,
                        checksum: None,
                        relation_name: None,
                    },
                ),
                (
                    "snapshot.proj.snap_orders".to_string(),
                    ManifestNode {
                        unique_id: "snapshot.proj.snap_orders".to_string(),
                        name: "snap_orders".to_string(),
                        resource_type: "snapshot".to_string(),
                        depends_on: DependsOn::default(),
                        config: ManifestConfig {
                            materialized: Some("snapshot".to_string()),
                            tags: vec![],
                        },
                        description: None,
                        path: Some("snapshots/snap_orders.sql".to_string()),
                        original_file_path: None,
                        package_name: None,
                        raw_code: None,
                        compiled_code: None,
                        checksum: None,
                        relation_name: None,
                    },
                ),
            ]),
            sources: HashMap::new(),
            exposures: HashMap::new(),
            semantic_models: HashMap::new(),
            metrics: HashMap::new(),
            saved_queries: HashMap::new(),
        };

        let graph = build_graph_from_parsed_manifest(&manifest).unwrap();
        assert_eq!(graph.node_count(), 2);

        let seed = graph
            .node_indices()
            .find(|&i| graph[i].node_type == NodeType::Seed)
            .expect("Should have a seed node");
        assert_eq!(graph[seed].label, "countries");

        let snap = graph
            .node_indices()
            .find(|&i| graph[i].node_type == NodeType::Snapshot)
            .expect("Should have a snapshot node");
        assert_eq!(graph[snap].label, "snap_orders");
    }

    #[test]
    fn test_build_graph_with_tests() {
        let manifest = Manifest {
            nodes: HashMap::from([
                (
                    "model.proj.orders".to_string(),
                    ManifestNode {
                        unique_id: "model.proj.orders".to_string(),
                        name: "orders".to_string(),
                        resource_type: "model".to_string(),
                        depends_on: DependsOn::default(),
                        config: ManifestConfig::default(),
                        description: None,
                        path: None,
                        original_file_path: None,
                        package_name: None,
                        raw_code: None,
                        compiled_code: None,
                        checksum: None,
                        relation_name: None,
                    },
                ),
                (
                    "test.proj.assert_positive".to_string(),
                    ManifestNode {
                        unique_id: "test.proj.assert_positive".to_string(),
                        name: "assert_positive".to_string(),
                        resource_type: "test".to_string(),
                        depends_on: DependsOn {
                            nodes: vec!["model.proj.orders".to_string()],
                        },
                        config: ManifestConfig::default(),
                        description: None,
                        path: Some("tests/assert_positive.sql".to_string()),
                        original_file_path: None,
                        package_name: None,
                        raw_code: None,
                        compiled_code: None,
                        checksum: None,
                        relation_name: None,
                    },
                ),
            ]),
            sources: HashMap::new(),
            exposures: HashMap::new(),
            semantic_models: HashMap::new(),
            metrics: HashMap::new(),
            saved_queries: HashMap::new(),
        };

        let graph = build_graph_from_parsed_manifest(&manifest).unwrap();
        assert_eq!(graph.node_count(), 2);
        assert_eq!(graph.edge_count(), 1);

        let test_node = graph
            .node_indices()
            .find(|&i| graph[i].node_type == NodeType::Test)
            .expect("Should have a test node");
        assert_eq!(graph[test_node].label, "assert_positive");
    }

    #[test]
    fn test_build_graph_empty_manifest() {
        let manifest = Manifest {
            nodes: HashMap::new(),
            sources: HashMap::new(),
            exposures: HashMap::new(),
            semantic_models: HashMap::new(),
            metrics: HashMap::new(),
            saved_queries: HashMap::new(),
        };

        let graph = build_graph_from_parsed_manifest(&manifest).unwrap();
        assert_eq!(graph.node_count(), 0);
        assert_eq!(graph.edge_count(), 0);
    }

    #[test]
    fn test_build_graph_missing_dependency() {
        // A node depends on something not in the manifest -- edge is skipped gracefully
        let manifest = Manifest {
            nodes: HashMap::from([(
                "model.proj.orders".to_string(),
                ManifestNode {
                    unique_id: "model.proj.orders".to_string(),
                    name: "orders".to_string(),
                    resource_type: "model".to_string(),
                    depends_on: DependsOn {
                        nodes: vec!["model.proj.nonexistent".to_string()],
                    },
                    config: ManifestConfig::default(),
                    description: None,
                    path: None,
                    original_file_path: None,
                    package_name: None,
                    raw_code: None,
                    compiled_code: None,
                    checksum: None,
                    relation_name: None,
                },
            )]),
            sources: HashMap::new(),
            exposures: HashMap::new(),
            semantic_models: HashMap::new(),
            metrics: HashMap::new(),
            saved_queries: HashMap::new(),
        };

        let graph = build_graph_from_parsed_manifest(&manifest).unwrap();
        assert_eq!(graph.node_count(), 1);
        assert_eq!(graph.edge_count(), 0); // Edge to nonexistent node is skipped
    }

    #[test]
    fn test_build_graph_optional_fields() {
        let manifest = Manifest {
            nodes: HashMap::from([(
                "model.proj.bare".to_string(),
                ManifestNode {
                    unique_id: "model.proj.bare".to_string(),
                    name: "bare".to_string(),
                    resource_type: "model".to_string(),
                    depends_on: DependsOn::default(),
                    config: ManifestConfig {
                        materialized: None,
                        tags: vec![],
                    },
                    description: None,
                    path: None,
                    original_file_path: None,
                    package_name: None,
                    raw_code: None,
                    compiled_code: None,
                    checksum: None,
                    relation_name: None,
                },
            )]),
            sources: HashMap::new(),
            exposures: HashMap::new(),
            semantic_models: HashMap::new(),
            metrics: HashMap::new(),
            saved_queries: HashMap::new(),
        };

        let graph = build_graph_from_parsed_manifest(&manifest).unwrap();
        let node = &graph[graph.node_indices().next().unwrap()];
        assert!(node.description.is_none());
        assert!(node.materialization.is_none());
        assert!(node.tags.is_empty());
        assert!(node.file_path.is_none());
    }

    #[test]
    fn test_build_graph_from_manifest_file() {
        let tmp = tempfile::tempdir().unwrap();
        let manifest_path = tmp.path().join("manifest.json");

        let manifest_json = r#"{
            "nodes": {
                "model.proj.stg_orders": {
                    "unique_id": "model.proj.stg_orders",
                    "name": "stg_orders",
                    "resource_type": "model",
                    "depends_on": { "nodes": ["source.proj.raw.orders"] },
                    "config": { "materialized": "view", "tags": [] },
                    "description": "Staged orders",
                    "path": "models/staging/stg_orders.sql"
                }
            },
            "sources": {
                "source.proj.raw.orders": {
                    "unique_id": "source.proj.raw.orders",
                    "name": "orders",
                    "source_name": "raw",
                    "resource_type": "source",
                    "description": "Raw orders",
                    "path": "models/staging/schema.yml"
                }
            },
            "exposures": {}
        }"#;

        fs::write(&manifest_path, manifest_json).unwrap();

        let graph = build_graph_from_manifest(&manifest_path).unwrap();
        assert_eq!(graph.node_count(), 2);
        assert_eq!(graph.edge_count(), 1);
    }

    #[test]
    fn test_build_graph_from_manifest_file_not_found() {
        let result = build_graph_from_manifest(Path::new("/nonexistent/manifest.json"));
        assert!(result.is_err());
    }

    #[test]
    fn test_build_graph_from_manifest_invalid_json() {
        let tmp = tempfile::tempdir().unwrap();
        let manifest_path = tmp.path().join("manifest.json");
        fs::write(&manifest_path, "not valid json").unwrap();

        let result = build_graph_from_manifest(&manifest_path);
        assert!(result.is_err());
    }

    #[test]
    fn test_build_graph_analysis_maps_to_model() {
        let manifest = Manifest {
            nodes: HashMap::from([(
                "analysis.proj.my_analysis".to_string(),
                ManifestNode {
                    unique_id: "analysis.proj.my_analysis".to_string(),
                    name: "my_analysis".to_string(),
                    resource_type: "analysis".to_string(),
                    depends_on: DependsOn::default(),
                    config: ManifestConfig::default(),
                    description: None,
                    path: None,
                    original_file_path: None,
                    package_name: None,
                    raw_code: None,
                    compiled_code: None,
                    checksum: None,
                    relation_name: None,
                },
            )]),
            sources: HashMap::new(),
            exposures: HashMap::new(),
            semantic_models: HashMap::new(),
            metrics: HashMap::new(),
            saved_queries: HashMap::new(),
        };

        let graph = build_graph_from_parsed_manifest(&manifest).unwrap();
        let node = &graph[graph.node_indices().next().unwrap()];
        assert_eq!(node.node_type, NodeType::Model);
    }

    #[test]
    fn test_build_graph_complex_chain() {
        // source -> stg_orders -> orders (with multiple deps)
        let manifest = Manifest {
            nodes: HashMap::from([
                (
                    "model.proj.stg_orders".to_string(),
                    ManifestNode {
                        unique_id: "model.proj.stg_orders".to_string(),
                        name: "stg_orders".to_string(),
                        resource_type: "model".to_string(),
                        depends_on: DependsOn {
                            nodes: vec!["source.proj.raw.orders".to_string()],
                        },
                        config: ManifestConfig {
                            materialized: Some("view".to_string()),
                            tags: vec![],
                        },
                        description: None,
                        path: None,
                        original_file_path: None,
                        package_name: None,
                        raw_code: None,
                        compiled_code: None,
                        checksum: None,
                        relation_name: None,
                    },
                ),
                (
                    "model.proj.stg_payments".to_string(),
                    ManifestNode {
                        unique_id: "model.proj.stg_payments".to_string(),
                        name: "stg_payments".to_string(),
                        resource_type: "model".to_string(),
                        depends_on: DependsOn {
                            nodes: vec!["source.proj.raw.payments".to_string()],
                        },
                        config: ManifestConfig::default(),
                        description: None,
                        path: None,
                        original_file_path: None,
                        package_name: None,
                        raw_code: None,
                        compiled_code: None,
                        checksum: None,
                        relation_name: None,
                    },
                ),
                (
                    "model.proj.orders".to_string(),
                    ManifestNode {
                        unique_id: "model.proj.orders".to_string(),
                        name: "orders".to_string(),
                        resource_type: "model".to_string(),
                        depends_on: DependsOn {
                            nodes: vec![
                                "model.proj.stg_orders".to_string(),
                                "model.proj.stg_payments".to_string(),
                            ],
                        },
                        config: ManifestConfig {
                            materialized: Some("table".to_string()),
                            tags: vec!["marts".to_string()],
                        },
                        description: Some("Order fact table".to_string()),
                        path: None,
                        original_file_path: None,
                        package_name: None,
                        raw_code: None,
                        compiled_code: None,
                        checksum: None,
                        relation_name: None,
                    },
                ),
            ]),
            sources: HashMap::from([
                (
                    "source.proj.raw.orders".to_string(),
                    ManifestSource {
                        unique_id: "source.proj.raw.orders".to_string(),
                        name: "orders".to_string(),
                        source_name: "raw".to_string(),
                        relation_name: None,
                        resource_type: "source".to_string(),
                        description: None,
                        path: None,
                        original_file_path: None,
                    },
                ),
                (
                    "source.proj.raw.payments".to_string(),
                    ManifestSource {
                        unique_id: "source.proj.raw.payments".to_string(),
                        name: "payments".to_string(),
                        source_name: "raw".to_string(),
                        relation_name: None,
                        resource_type: "source".to_string(),
                        description: None,
                        path: None,
                        original_file_path: None,
                    },
                ),
            ]),
            exposures: HashMap::new(),
            semantic_models: HashMap::new(),
            metrics: HashMap::new(),
            saved_queries: HashMap::new(),
        };

        let graph = build_graph_from_parsed_manifest(&manifest).unwrap();
        // 2 sources + 3 models = 5 nodes
        assert_eq!(graph.node_count(), 5);
        // source.raw.orders -> stg_orders, source.raw.payments -> stg_payments,
        // stg_orders -> orders, stg_payments -> orders = 4 edges
        assert_eq!(graph.edge_count(), 4);
    }

    #[test]
    fn test_build_graph_from_fixture_manifest() {
        let fixture_path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/simple_project/target/manifest.json");

        if !fixture_path.exists() {
            // Skip if fixture not yet created
            return;
        }

        let graph = build_graph_from_manifest(&fixture_path).unwrap();

        // The fixture has: 3 sources, 3 staging models, 2 mart models, 1 seed, 1 test, 1 exposure
        // = 11 nodes total
        assert!(
            graph.node_count() >= 10,
            "Expected at least 10 nodes, got {}",
            graph.node_count()
        );

        // Check we have all node types present
        let has_source = graph
            .node_indices()
            .any(|i| graph[i].node_type == NodeType::Source);
        let has_model = graph
            .node_indices()
            .any(|i| graph[i].node_type == NodeType::Model);
        let has_seed = graph
            .node_indices()
            .any(|i| graph[i].node_type == NodeType::Seed);
        let has_test = graph
            .node_indices()
            .any(|i| graph[i].node_type == NodeType::Test);
        let has_exposure = graph
            .node_indices()
            .any(|i| graph[i].node_type == NodeType::Exposure);

        assert!(has_source, "Should have source nodes");
        assert!(has_model, "Should have model nodes");
        assert!(has_seed, "Should have seed nodes");
        assert!(has_test, "Should have test nodes");
        assert!(has_exposure, "Should have exposure nodes");

        // Check edges exist
        assert!(graph.edge_count() > 0, "Should have edges");
    }
}
