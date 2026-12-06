//! dbt node selection syntax (`--select` / `--exclude`).
//!
//! - space-separated criteria are a union, comma-separated ones an
//!   intersection: `tag:nightly,path:models/marts orders`;
//! - graph operators: `+m` (m and its ancestors), `m+` (descendants),
//!   `2+m` / `m+1` (limited depth), `@m` (descendants and their ancestors);
//! - methods: `fqn` (default), `tag`, `path`, `file`, `package`,
//!   `config.materialized`, `source`, `resource_type`, `exposure`, `metric`, `saved_query`,
//!   `access`, `group`; values take `*` and `?` wildcards.
//!
//! A bare value is a path when it contains `/` or ends in `.sql`/`.py`,
//! otherwise an fqn: the node's name, or a dotted prefix of
//! `project.folder….name` (`my_project.staging`, `staging.*` when the
//! project name is unknown).

use std::collections::{HashSet, VecDeque};
use std::path::{Component, Path};

use petgraph::stable_graph::NodeIndex;
use petgraph::Direction;

use super::governance::Governance;
use super::lint::model_name;
use super::types::{LineageGraph, NodeData, NodeType};

/// What a selection needs besides the graph.
#[derive(Debug, Default, Clone, Copy)]
pub struct SelectContext<'a> {
    /// dbt project name, the first fqn component of project nodes.
    pub project_name: Option<&'a str>,
    /// Project root, to make absolute file paths relative.
    pub project_dir: Option<&'a Path>,
    /// Schema YAML governance, for `access:` and `group:`.
    pub governance: Option<&'a Governance>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Method {
    Fqn,
    Tag,
    Path,
    File,
    Package,
    Materialized,
    Source,
    ResourceType,
    Exposure,
    Metric,
    SavedQuery,
    Access,
    Group,
}

impl Method {
    fn from_prefix(prefix: &str) -> Result<Self, String> {
        Ok(match prefix {
            "fqn" => Method::Fqn,
            "tag" => Method::Tag,
            "path" => Method::Path,
            "file" => Method::File,
            "package" => Method::Package,
            "config.materialized" => Method::Materialized,
            "source" => Method::Source,
            "resource_type" => Method::ResourceType,
            "exposure" => Method::Exposure,
            "metric" => Method::Metric,
            "saved_query" => Method::SavedQuery,
            "access" => Method::Access,
            "group" => Method::Group,
            "state" | "result" | "source_status" => {
                return Err(format!(
                    "`{prefix}:` needs dbt artifacts; use `dbt-lineage plan --base <ref>` for changed models"
                ))
            }
            other if other.starts_with("config.") => {
                return Err(format!(
                    "`{other}:` is not supported; only `config.materialized:` is"
                ))
            }
            other => {
                return Err(format!(
                    "unknown selector method `{other}:` (supported: fqn, tag, path, file, package, \
                     config.materialized, source, resource_type, exposure, metric, saved_query, access, group)"
                ))
            }
        })
    }
}

/// One criterion with its graph operators, e.g. `2+tag:nightly+`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Criterion {
    pub method: Method,
    pub value: String,
    /// `+` before: ancestors, `Some(None)` for all, `Some(Some(n))` for n levels.
    pub parents: Option<Option<usize>>,
    /// `+` after: descendants.
    pub children: Option<Option<usize>>,
    /// `@` before: descendants plus all their ancestors.
    pub at: bool,
}

/// A parsed `--select` / `--exclude` expression: a union of intersections.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Selection {
    pub union: Vec<Vec<Criterion>>,
}

impl Selection {
    pub fn parse(input: &str) -> Result<Self, String> {
        let union = input
            .split_whitespace()
            .map(|group| {
                group
                    .split(',')
                    .filter(|s| !s.is_empty())
                    .map(parse_criterion)
                    .collect::<Result<Vec<_>, _>>()
            })
            .filter(|r| !matches!(r, Ok(v) if v.is_empty()))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self { union })
    }

    pub fn is_empty(&self) -> bool {
        self.union.is_empty()
    }

    /// Nodes the expression selects.
    pub fn select(&self, graph: &LineageGraph, ctx: &SelectContext) -> HashSet<NodeIndex> {
        let mut out = HashSet::new();
        for group in &self.union {
            let mut sets = group.iter().map(|c| select_criterion(graph, c, ctx));
            let Some(first) = sets.next() else { continue };
            out.extend(sets.fold(first, |acc, s| acc.intersection(&s).copied().collect()));
        }
        out
    }
}

/// `select` (everything when `None`) minus `exclude`.
pub fn select_nodes(
    graph: &LineageGraph,
    select: Option<&Selection>,
    exclude: Option<&Selection>,
    ctx: &SelectContext,
) -> HashSet<NodeIndex> {
    let mut nodes: HashSet<NodeIndex> = match select.filter(|s| !s.is_empty()) {
        Some(s) => s.select(graph, ctx),
        None => graph.node_indices().collect(),
    };
    if let Some(ex) = exclude {
        for idx in ex.select(graph, ctx) {
            nodes.remove(&idx);
        }
    }
    nodes
}

fn parse_depth(digits: &str) -> Result<Option<usize>, String> {
    if digits.is_empty() {
        Ok(None)
    } else {
        digits
            .parse()
            .map(Some)
            .map_err(|_| format!("bad graph operator depth `{digits}`"))
    }
}

fn parse_criterion(raw: &str) -> Result<Criterion, String> {
    let mut s = raw;
    let at = s.starts_with('@');
    if at {
        s = &s[1..];
    }
    let mut parents = None;
    let digits = s.chars().take_while(|c| c.is_ascii_digit()).count();
    if s[digits..].starts_with('+') {
        parents = Some(parse_depth(&s[..digits])?);
        s = &s[digits + 1..];
    }
    let mut children = None;
    let trailing = s.chars().rev().take_while(|c| c.is_ascii_digit()).count();
    let body = &s[..s.len() - trailing];
    if let Some(stripped) = body.strip_suffix('+') {
        children = Some(parse_depth(&s[s.len() - trailing..])?);
        s = stripped;
    }
    if at && parents.is_some() {
        return Err(format!("`{raw}`: `@` and a leading `+` can't be combined"));
    }
    if s.is_empty() {
        return Err(format!("`{raw}`: missing selector value"));
    }
    let (method, value) = match s.split_once(':') {
        Some((prefix, value)) => (Method::from_prefix(prefix)?, value),
        None if s.contains('/') || s.ends_with(".sql") || s.ends_with(".py") => (Method::Path, s),
        None => (Method::Fqn, s),
    };
    if value.is_empty() {
        return Err(format!("`{raw}`: missing selector value"));
    }
    Ok(Criterion {
        method,
        value: value.to_string(),
        parents,
        children,
        at,
    })
}

fn select_criterion(
    graph: &LineageGraph,
    c: &Criterion,
    ctx: &SelectContext,
) -> HashSet<NodeIndex> {
    let matched: Vec<NodeIndex> = graph
        .node_indices()
        .filter(|&i| graph[i].node_type != NodeType::Phantom && matches(&graph[i], c, ctx))
        .collect();
    let mut out: HashSet<NodeIndex> = matched.iter().copied().collect();
    if c.at {
        let descendants = walk(graph, &matched, Direction::Outgoing, None);
        let all: Vec<NodeIndex> = descendants.iter().copied().collect();
        out.extend(walk(graph, &all, Direction::Incoming, None));
        out.extend(descendants);
    }
    if let Some(depth) = c.parents {
        out.extend(walk(graph, &matched, Direction::Incoming, depth));
    }
    if let Some(depth) = c.children {
        out.extend(walk(graph, &matched, Direction::Outgoing, depth));
    }
    out
}

/// `starts` and every node reachable from them within `depth` steps.
fn walk(
    graph: &LineageGraph,
    starts: &[NodeIndex],
    dir: Direction,
    depth: Option<usize>,
) -> HashSet<NodeIndex> {
    let mut seen: HashSet<NodeIndex> = starts.iter().copied().collect();
    let mut queue: VecDeque<(NodeIndex, usize)> = starts.iter().map(|&s| (s, 0)).collect();
    while let Some((idx, d)) = queue.pop_front() {
        if depth.is_some_and(|max| d >= max) {
            continue;
        }
        for next in graph.neighbors_directed(idx, dir) {
            if seen.insert(next) {
                queue.push_back((next, d + 1));
            }
        }
    }
    seen
}

fn matches(node: &NodeData, c: &Criterion, ctx: &SelectContext) -> bool {
    let v = c.value.as_str();
    match c.method {
        Method::Fqn => fqn_matches(node, v, ctx),
        Method::Tag => node.tags.iter().any(|t| glob(v, t)),
        Method::Path => relative_path(node, ctx).is_some_and(|p| path_matches(v, &p)),
        Method::File => node.file_path.as_ref().is_some_and(|p| {
            let name = p.file_name().and_then(|n| n.to_str()).unwrap_or_default();
            let stem = p.file_stem().and_then(|n| n.to_str()).unwrap_or_default();
            glob(v, name) || glob(v, stem)
        }),
        Method::Package => package(node, ctx).is_some_and(|p| glob(v, p)),
        Method::Materialized => node.materialization.as_deref().is_some_and(|m| glob(v, m)),
        Method::Source => {
            node.node_type == NodeType::Source
                && (glob(v, &node.label)
                    || node
                        .label
                        .split_once('.')
                        .is_some_and(|(source, _)| glob(v, source)))
        }
        Method::ResourceType => node.node_type.label() == v,
        Method::Exposure => node.node_type == NodeType::Exposure && glob(v, &node.label),
        Method::Metric => node.node_type == NodeType::Metric && glob(v, &node.label),
        Method::SavedQuery => node.node_type == NodeType::SavedQuery && glob(v, &node.label),
        Method::Access => {
            // dbt's default access is `protected`.
            node.node_type == NodeType::Model
                && governance(node, ctx)
                    .and_then(|g| g.access.as_deref())
                    .unwrap_or("protected")
                    == v
        }
        Method::Group => governance(node, ctx)
            .and_then(|g| g.group.as_deref())
            .is_some_and(|g| glob(v, g)),
    }
}

fn governance<'a>(
    node: &NodeData,
    ctx: &SelectContext<'a>,
) -> Option<&'a super::governance::ModelGovernance> {
    ctx.governance?.get(model_name(&node.label))
}

/// Node file path relative to the project root, `/`-separated.
fn relative_path(node: &NodeData, ctx: &SelectContext) -> Option<String> {
    let path = node.file_path.as_deref()?;
    let rel = ctx
        .project_dir
        .and_then(|d| path.strip_prefix(d).ok())
        .unwrap_or(path);
    let parts: Vec<&str> = rel
        .components()
        .filter_map(|c| match c {
            Component::Normal(s) => s.to_str(),
            _ => None,
        })
        .collect();
    Some(parts.join("/"))
}

/// `models/staging` selects the folder and everything under it; globs match
/// the whole path.
fn path_matches(selector: &str, path: &str) -> bool {
    let sel = selector.trim_start_matches("./").trim_end_matches('/');
    path == sel || path.starts_with(&format!("{sel}/")) || glob(sel, path)
}

/// Package of a node: the `dbt_packages/<name>` it lives in, else the project.
fn package<'a>(node: &'a NodeData, ctx: &SelectContext<'a>) -> Option<&'a str> {
    if let Some(path) = &node.file_path {
        let mut comps = path.components().filter_map(|c| c.as_os_str().to_str());
        if comps.any(|c| c == "dbt_packages") {
            return comps.next();
        }
    }
    ctx.project_name
}

/// dbt's fqn: package, folders under the resource path, name.
fn fqn<'a>(node: &'a NodeData, ctx: &SelectContext<'a>) -> (Option<&'a str>, Vec<String>) {
    let name = match node.node_type {
        NodeType::Model => model_name(&node.label).to_string(),
        _ => node.label.clone(),
    };
    let mut parts = Vec::new();
    // Sources too: dbt puts their YAML file's folders before `source.table`.
    if let Some(rel) = relative_path(node, ctx) {
        let comps: Vec<&str> = rel.split('/').collect();
        // Skip `dbt_packages/<pkg>/` and the resource folder (`models/`).
        let start = comps
            .iter()
            .position(|c| *c == "dbt_packages")
            .map_or(1, |i| i + 3);
        if comps.len() > start {
            parts.extend(comps[start..comps.len() - 1].iter().map(|s| s.to_string()));
        }
    }
    // Source labels are `source.table`; dots act as namespace separators.
    parts.extend(name.split('.').map(str::to_string));
    (package(node, ctx), parts)
}

/// dbt-core's `FQNSelectorMethod`: the selector equals the node name, or its
/// dotted parts match the fqn from the start (`*` ends the match). Without a
/// known project name, the first part matches any package.
fn fqn_matches(node: &NodeData, selector: &str, ctx: &SelectContext) -> bool {
    let (pkg, parts) = fqn(node, ctx);
    let leaf = parts.last().map(String::as_str).unwrap_or_default();
    if glob(selector, leaf) || glob(selector, &node.label) {
        return true;
    }
    let sel: Vec<&str> = selector.split('.').collect();
    let (first, rest) = (sel[0], &sel[1..]);
    let pkg_ok = pkg.is_none_or(|p| glob(first, p));
    if pkg_ok && rest.is_empty() {
        // `my_project` selects the whole project or package.
        return pkg.is_some();
    }
    let prefix =
        |sel: &[&str]| sel.len() <= parts.len() && sel.iter().zip(&parts).all(|(s, p)| glob(s, p));
    (pkg_ok && prefix(rest)) || (pkg.is_none() && prefix(&sel))
}

/// Shell-style wildcard match: `*` any run, `?` one character.
pub fn glob(pattern: &str, text: &str) -> bool {
    if !pattern.contains(['*', '?']) {
        return pattern == text;
    }
    let (p, t): (Vec<char>, Vec<char>) = (pattern.chars().collect(), text.chars().collect());
    let (mut pi, mut ti, mut star, mut mark) = (0, 0, None, 0);
    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star = Some(pi);
            mark = ti;
            pi += 1;
        } else if let Some(s) = star {
            pi = s + 1;
            mark += 1;
            ti = mark;
        } else {
            return false;
        }
    }
    p[pi..].iter().all(|&c| c == '*')
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::governance::ModelGovernance;
    use crate::graph::types::{EdgeData, EdgeType};
    use std::collections::BTreeMap;
    use std::path::PathBuf;

    fn node(label: &str, ty: NodeType, path: Option<&str>, tags: &[&str]) -> NodeData {
        NodeData {
            unique_id: format!("{}.{label}", ty.label()),
            label: label.into(),
            node_type: ty,
            file_path: path.map(PathBuf::from),
            description: None,
            materialization: Some("view".into()),
            tags: tags.iter().map(|t| t.to_string()).collect(),
            columns: vec![],
        }
    }

    /// raw.orders → stg_orders → int_orders → orders → report (exposure)
    ///                         ↘ customers;  pkg_model (package)
    fn graph() -> (LineageGraph, BTreeMap<&'static str, NodeIndex>) {
        let mut g = LineageGraph::new();
        let mut ix = BTreeMap::new();
        for (label, ty, path, tags) in [
            (
                "raw.orders",
                NodeType::Source,
                Some("models/staging/sources.yml"),
                vec![],
            ),
            (
                "stg_orders",
                NodeType::Model,
                Some("models/staging/stg_orders.sql"),
                vec!["daily"],
            ),
            (
                "int_orders",
                NodeType::Model,
                Some("models/intermediate/int_orders.sql"),
                vec![],
            ),
            (
                "orders",
                NodeType::Model,
                Some("models/marts/orders.sql"),
                vec!["daily", "finance"],
            ),
            (
                "customers",
                NodeType::Model,
                Some("models/marts/core/customers.sql"),
                vec![],
            ),
            (
                "report",
                NodeType::Exposure,
                Some("models/marts/exposures.yml"),
                vec![],
            ),
            (
                "pkg_model",
                NodeType::Model,
                Some("dbt_packages/utils/models/pkg_model.sql"),
                vec![],
            ),
        ] {
            ix.insert(label, g.add_node(node(label, ty, path, &tags)));
        }
        for (a, b) in [
            ("raw.orders", "stg_orders"),
            ("stg_orders", "int_orders"),
            ("int_orders", "orders"),
            ("orders", "report"),
            ("stg_orders", "customers"),
        ] {
            g.add_edge(
                ix[a],
                ix[b],
                EdgeData {
                    edge_type: EdgeType::Ref,
                },
            );
        }
        g[ix["orders"]].materialization = Some("table".into());
        (g, ix)
    }

    fn names(g: &LineageGraph, set: &HashSet<NodeIndex>) -> Vec<String> {
        let mut v: Vec<String> = set.iter().map(|&i| g[i].label.clone()).collect();
        v.sort();
        v
    }

    fn sel(expr: &str, ctx: &SelectContext) -> Vec<String> {
        let (g, _) = graph();
        names(&g, &Selection::parse(expr).unwrap().select(&g, ctx))
    }

    const CTX: SelectContext = SelectContext {
        project_name: Some("shop"),
        project_dir: None,
        governance: None,
    };

    #[test]
    fn union_and_intersection() {
        // As in dbt, a bare name also matches a source table of that name.
        assert_eq!(
            sel("orders customers", &CTX),
            ["customers", "orders", "raw.orders"]
        );
        assert_eq!(
            sel("orders,resource_type:model customers", &CTX),
            ["customers", "orders"]
        );
        assert_eq!(sel("tag:daily,path:models/marts", &CTX), ["orders"]);
        assert_eq!(sel("tag:daily", &CTX), ["orders", "stg_orders"]);
    }

    #[test]
    fn graph_operators() {
        assert_eq!(
            sel("+int_orders", &CTX),
            ["int_orders", "raw.orders", "stg_orders"]
        );
        assert_eq!(sel("1+int_orders", &CTX), ["int_orders", "stg_orders"]);
        assert_eq!(sel("int_orders+", &CTX), ["int_orders", "orders", "report"]);
        assert_eq!(
            sel("stg_orders+1", &CTX),
            ["customers", "int_orders", "stg_orders"]
        );
        assert_eq!(
            sel("@int_orders", &CTX),
            ["int_orders", "orders", "raw.orders", "report", "stg_orders"]
        );
    }

    #[test]
    fn fqn_paths_and_wildcards() {
        assert_eq!(sel("shop.marts", &CTX), ["customers", "orders", "report"]);
        assert_eq!(sel("shop.marts.core", &CTX), ["customers"]);
        assert_eq!(sel("shop.staging", &CTX), ["raw.orders", "stg_orders"]);
        assert_eq!(sel("shop.staging.raw", &CTX), ["raw.orders"]);
        assert_eq!(sel("shop.marts.*", &CTX), ["customers", "orders", "report"]);
        assert_eq!(sel("utils", &CTX), ["pkg_model"]);
        assert_eq!(sel("*_orders", &CTX), ["int_orders", "stg_orders"]);
        // Unknown project name: the first part matches any package, or the
        // selector starts at the folders.
        let anon = SelectContext::default();
        assert_eq!(sel("marts.core", &anon), ["customers"]);
        assert_eq!(sel("whatever.marts.core", &anon), ["customers"]);
        assert_eq!(sel("models/marts/core", &CTX), ["customers"]);
        assert_eq!(sel("path:models/mart", &CTX), Vec::<String>::new());
        assert_eq!(sel("path:models/*/core/*.sql", &CTX), ["customers"]);
    }

    #[test]
    fn methods() {
        assert_eq!(sel("source:raw", &CTX), ["raw.orders"]);
        assert_eq!(
            sel("source:raw.orders+1", &CTX),
            ["raw.orders", "stg_orders"]
        );
        assert_eq!(sel("resource_type:exposure", &CTX), ["report"]);
        assert_eq!(sel("exposure:report", &CTX), ["report"]);
        assert!(sel("saved_query:*", &CTX).is_empty());
        assert_eq!(
            sel("+exposure:report,resource_type:model", &CTX),
            ["int_orders", "orders", "stg_orders"]
        );
        assert_eq!(sel("config.materialized:table", &CTX), ["orders"]);
        assert_eq!(sel("package:utils", &CTX), ["pkg_model"]);
        assert_eq!(sel("file:stg_orders.sql", &CTX), ["stg_orders"]);
        let gov: Governance = [(
            "orders".to_string(),
            ModelGovernance {
                access: Some("public".into()),
                group: Some("finance".into()),
                ..Default::default()
            },
        )]
        .into();
        let ctx = SelectContext {
            governance: Some(&gov),
            ..CTX
        };
        assert_eq!(sel("access:public", &ctx), ["orders"]);
        assert_eq!(sel("group:fin*", &ctx), ["orders"]);
        assert!(sel("access:protected", &ctx).contains(&"customers".to_string()));
    }

    #[test]
    fn exclude() {
        let (g, _) = graph();
        let s = Selection::parse("tag:daily+").unwrap();
        let ex = Selection::parse("resource_type:exposure int_orders").unwrap();
        let got = select_nodes(&g, Some(&s), Some(&ex), &CTX);
        assert_eq!(names(&g, &got), ["customers", "orders", "stg_orders"]);
        let all = select_nodes(&g, None, Some(&ex), &CTX);
        assert_eq!(all.len(), g.node_count() - 2);
    }

    #[test]
    fn parse_errors() {
        assert!(Selection::parse("state:modified")
            .unwrap_err()
            .contains("plan --base"));
        assert!(Selection::parse("config.schema:x").is_err());
        assert!(Selection::parse("nope:x")
            .unwrap_err()
            .contains("unknown selector method"));
        assert!(Selection::parse("@+x").is_err());
        assert!(Selection::parse("tag:").is_err());
        assert!(Selection::parse("  ").unwrap().is_empty());
    }

    #[test]
    fn glob_basics() {
        assert!(glob("stg_*", "stg_orders"));
        assert!(glob("*orders", "stg_orders"));
        assert!(glob("s?g_*s", "stg_orders"));
        assert!(!glob("stg_*", "int_orders"));
        assert!(glob("a*b*c", "aXXbYYc"));
        assert!(!glob("a*b*c", "aXXbYY"));
    }
}
