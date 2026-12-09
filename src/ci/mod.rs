//! Platform-agnostic CI support for `dbt-lineage ci`.
//!
//! Everything a PR/MR integration needs lives here so that the per-platform
//! wrappers (GitHub Action, GitLab component, Bitbucket Pipe, Azure task) stay
//! thin: detect the CI platform and target branch from the environment, run
//! the analyses, render one Markdown report, and decide whether the job fails.

pub mod annotations;
pub mod comment;

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt::Write as _;

use petgraph::stable_graph::NodeIndex;
use petgraph::visit::EdgeRef;
use petgraph::Direction;
use serde::Serialize;

use crate::graph::diff::{DiffStatus, LineageDiff};
use crate::graph::lint::{LintReport, LintSeverity};
use crate::graph::plan::PlanReport;
use crate::graph::summary::SummaryReport;
use crate::graph::types::{LineageGraph, NodeType};
use crate::parser::manifest_check::ManifestCheckReport;

/// Hidden marker so wrappers can find and update their previous comment.
pub const COMMENT_MARKER: &str = "<!-- dbt-lineage -->";

/// Max lint findings / changed nodes listed individually before truncating.
const MAX_ROWS: usize = 25;

/// Max nodes drawn in the impact diagram before truncating.
const MAX_DIAGRAM_NODES: usize = 40;

/// CI platform the process is running on, detected from well-known env vars.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Platform {
    GitHub,
    GitLab,
    Bitbucket,
    AzureDevOps,
    Unknown,
}

impl Platform {
    pub fn detect(env: &HashMap<String, String>) -> Self {
        let set = |k: &str| env.get(k).is_some_and(|v| !v.is_empty());
        if set("GITHUB_ACTIONS") {
            Platform::GitHub
        } else if set("GITLAB_CI") {
            Platform::GitLab
        } else if set("BITBUCKET_BUILD_NUMBER") {
            Platform::Bitbucket
        } else if set("TF_BUILD") {
            Platform::AzureDevOps
        } else {
            Platform::Unknown
        }
    }

    /// Target branch of the current PR/MR, if the platform exposes one.
    pub fn target_branch(self, env: &HashMap<String, String>) -> Option<String> {
        let key = match self {
            Platform::GitHub => "GITHUB_BASE_REF",
            Platform::GitLab => "CI_MERGE_REQUEST_TARGET_BRANCH_NAME",
            Platform::Bitbucket => "BITBUCKET_PR_DESTINATION_BRANCH",
            Platform::AzureDevOps => "SYSTEM_PULLREQUEST_TARGETBRANCH",
            Platform::Unknown => return None,
        };
        env.get(key)
            .map(|v| v.trim().trim_start_matches("refs/heads/").to_string())
            .filter(|v| !v.is_empty())
    }
}

/// Conditions that make `dbt-lineage ci report` exit non-zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum FailOn {
    /// Any error-severity lint finding.
    LintErrors,
    /// A base ref was given but the rebuild plan is empty.
    PlanEmpty,
    /// `target/manifest.json` (or `--manifest`) is out of sync with the SQL files.
    ManifestStale,
    /// A governed model (contract, public/protected access, versions) changed
    /// in a way that breaks its consumers.
    BreakingChanges,
    /// `--verify` found a dependency in manifest.json that parsing missed.
    VerifyMissed,
    /// An error-severity lint finding this PR introduces (needs a base ref).
    NewLintErrors,
    /// A model the PR adds or modifies fails a changed-models check.
    ChangedModels,
    /// Never fail (report only).
    Never,
}

/// Sections of the Markdown report that `--hide-sections` can leave out.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum ReportSection {
    /// Breaking changes to governed models.
    BreakingChanges,
    /// Changed nodes vs. the base ref.
    Changes,
    /// Checks on the models the PR adds or modifies.
    ChangedModels,
    /// Downstream users of changed columns.
    ColumnImpact,
    /// "Lineage may be incomplete".
    Gaps,
    /// Parsed lineage vs. manifest.json (`--verify`).
    Verify,
    /// Mermaid impact diagram.
    Impact,
    /// Rebuild plan.
    Plan,
    /// manifest.json freshness.
    Manifest,
    /// Lint findings.
    Lint,
    /// Project summary.
    Summary,
}

/// One section that could not be computed, kept so the report can say so
/// instead of silently dropping it.
#[derive(Debug, Clone, Serialize)]
pub struct SectionError {
    pub section: &'static str,
    pub message: String,
}

/// Everything the CI report renders. Each analysis is optional: `None` means
/// it was not requested (or failed, see `errors`).
#[derive(Debug, Default)]
pub struct CiReport {
    pub summary: Option<SummaryReport>,
    pub diff: Option<LineageDiff>,
    pub plan: Option<PlanReport>,
    pub lint: Option<LintReport>,
    pub manifest_check: Option<ManifestCheckReport>,
    /// Mermaid diagram of changed nodes and their downstream (see [`impact_mermaid`]).
    pub impact_diagram: Option<String>,
    /// Models in the impact path whose lineage may be incomplete.
    pub lineage_gaps: Vec<crate::graph::gaps::LineageGap>,
    /// Parsed lineage compared with manifest.json (`--verify`).
    pub verify: Option<crate::graph::verify::VerifyReport>,
    pub errors: Vec<SectionError>,
    /// Sections left out of the Markdown; they still count for `--fail-on`.
    pub hidden: Vec<ReportSection>,
    /// Lint findings this PR introduces or fixes (needs a base ref).
    pub lint_delta: Option<crate::graph::pr_checks::LintDelta>,
    /// Added or modified models and the checks they fail.
    pub changed_models: Vec<crate::graph::pr_checks::ChangedModel>,
    /// Unit tests on or reading changed models.
    pub unit_tests: Vec<crate::graph::pr_checks::TouchedUnitTest>,
}

impl CiReport {
    /// Human-readable reasons the job should fail, given the `--fail-on` set.
    pub fn failures(&self, fail_on: &[FailOn]) -> Vec<String> {
        let mut out = Vec::new();
        for cond in fail_on {
            match cond {
                FailOn::LintErrors => {
                    if let Some(lint) = &self.lint {
                        let n = lint.count_by_severity(LintSeverity::Error);
                        if n > 0 {
                            out.push(format!("lint reported {n} error-severity finding(s)"));
                        }
                    }
                }
                FailOn::PlanEmpty => {
                    if let Some(plan) = &self.plan {
                        if plan.selectors.is_empty() {
                            out.push("rebuild plan is empty".to_string());
                        }
                    }
                }
                FailOn::VerifyMissed => {
                    if let Some(v) = self.verify.as_ref().filter(|v| !v.found_everything()) {
                        out.push(format!(
                            "parsing missed {} dependencies and {} models that dbt records",
                            v.missing.len(),
                            v.only_in_manifest.len()
                        ));
                    }
                }
                FailOn::NewLintErrors => {
                    if let (Some(lint), Some(delta)) = (&self.lint, &self.lint_delta) {
                        let n = lint
                            .findings
                            .iter()
                            .filter(|f| f.severity == LintSeverity::Error && delta.is_new(f))
                            .count();
                        if n > 0 {
                            out.push(format!(
                                "this PR introduces {n} error-severity lint finding(s)"
                            ));
                        }
                    }
                }
                FailOn::ChangedModels => {
                    let n = self
                        .changed_models
                        .iter()
                        .filter(|m| !m.missing.is_empty())
                        .count();
                    if n > 0 {
                        out.push(format!(
                            "{n} changed model(s) fail the changed-models checks"
                        ));
                    }
                }
                FailOn::Never => {}
                FailOn::BreakingChanges => {
                    if let Some(diff) = &self.diff {
                        let n = diff.breaking_changes.len();
                        if n > 0 {
                            out.push(format!("{n} breaking change(s) to governed models"));
                        }
                    }
                }
                FailOn::ManifestStale => {
                    if let Some(check) = &self.manifest_check {
                        if check.is_stale {
                            out.push("manifest.json is stale".to_string());
                        }
                    }
                }
            }
        }
        out
    }

    /// Selector for `dbt run -s`, empty when there is no plan.
    pub fn selector(&self) -> String {
        self.plan
            .as_ref()
            .map(|p| p.selector_string())
            .unwrap_or_default()
    }
}

/// Render the report as GitHub/GitLab/Bitbucket-compatible Markdown.
pub fn render_markdown(report: &CiReport) -> String {
    let mut md = String::new();
    let _ = writeln!(md, "{COMMENT_MARKER}");
    let _ = writeln!(md, "## dbt-lineage report\n");
    let shown = |s: ReportSection| !report.hidden.contains(&s);

    if let Some(diff) = report
        .diff
        .as_ref()
        .filter(|d| !d.breaking_changes.is_empty() && shown(ReportSection::BreakingChanges))
    {
        let _ = writeln!(md, "### Breaking changes\n");
        let _ = writeln!(
            md,
            "Changes to governed models (contracts, access, versions) that can break their consumers.\n"
        );
        let _ = writeln!(md, "| Model | Change | Detail |");
        let _ = writeln!(md, "| --- | --- | --- |");
        for c in &diff.breaking_changes {
            let _ = writeln!(md, "| `{}` | {} | {} |", c.model, c.kind, escape(&c.detail));
        }
        md.push('\n');
    }
    if let Some(diff) = &report.diff {
        if shown(ReportSection::Changes) {
            render_diff_section(&mut md, diff);
        }
        if shown(ReportSection::ColumnImpact) {
            render_column_impact_section(&mut md, diff);
        }
    }
    if shown(ReportSection::ChangedModels) {
        render_changed_models_section(&mut md, &report.changed_models, &report.unit_tests);
    }
    if shown(ReportSection::Gaps) {
        render_gaps_section(&mut md, &report.lineage_gaps);
    }
    if let Some(v) = report
        .verify
        .as_ref()
        .filter(|_| shown(ReportSection::Verify))
    {
        render_verify_section(&mut md, v);
    }
    if let Some(diagram) = report
        .impact_diagram
        .as_ref()
        .filter(|_| shown(ReportSection::Impact))
    {
        let _ = writeln!(md, "### Impact\n");
        let _ = writeln!(
            md,
            "Changed nodes (green: added, yellow: modified) and everything downstream of them.\n"
        );
        let _ = writeln!(md, "{diagram}");
    }
    if let Some(plan) = report.plan.as_ref().filter(|_| shown(ReportSection::Plan)) {
        render_plan_section(&mut md, plan);
    }
    if let Some(check) = report
        .manifest_check
        .as_ref()
        .filter(|_| shown(ReportSection::Manifest))
    {
        render_manifest_section(&mut md, check);
    }
    if let Some(lint) = report.lint.as_ref().filter(|_| shown(ReportSection::Lint)) {
        render_lint_section(&mut md, lint, report.lint_delta.as_ref());
    }
    if let Some(summary) = report
        .summary
        .as_ref()
        .filter(|_| shown(ReportSection::Summary))
    {
        render_summary_section(&mut md, summary);
    }
    if !report.errors.is_empty() {
        let _ = writeln!(md, "### Skipped sections\n");
        for e in &report.errors {
            let _ = writeln!(md, "- **{}**: {}", e.section, escape(&e.message));
        }
        md.push('\n');
    }
    md.trim_end().to_string() + "\n"
}

fn render_diff_section(md: &mut String, diff: &LineageDiff) {
    let s = &diff.summary;
    let _ = writeln!(md, "### Changes vs. `{}`\n", diff.base_ref);
    if s.nodes_added + s.nodes_removed + s.nodes_modified + s.edges_added + s.edges_removed == 0 {
        let _ = writeln!(md, "No lineage changes.\n");
        return;
    }
    let _ = writeln!(
        md,
        "**{}** added · **{}** modified · **{}** removed nodes · **{}** added / **{}** removed edges\n",
        s.nodes_added, s.nodes_modified, s.nodes_removed, s.edges_added, s.edges_removed
    );
    let changed: Vec<_> = diff
        .nodes
        .iter()
        .filter(|n| n.status != DiffStatus::Unchanged)
        .collect();
    if changed.is_empty() {
        return;
    }
    let _ = writeln!(md, "| Status | Node | Type | Details |");
    let _ = writeln!(md, "| --- | --- | --- | --- |");
    for n in changed.iter().take(MAX_ROWS) {
        let _ = writeln!(
            md,
            "| {} | `{}` | {} | {} |",
            n.status.label(),
            n.label,
            n.node_type,
            escape(&n.changes.join("; "))
        );
    }
    if changed.len() > MAX_ROWS {
        let _ = writeln!(md, "\n…and {} more.", changed.len() - MAX_ROWS);
    }
    md.push('\n');
}

fn render_column_impact_section(md: &mut String, diff: &LineageDiff) {
    if diff.column_impacts.is_empty() {
        return;
    }
    let _ = writeln!(md, "### Column impact\n");
    let _ = writeln!(
        md,
        "These columns were removed (or renamed) but downstream columns are computed from them.\n"
    );
    let _ = writeln!(md, "| Removed column | Used by |");
    let _ = writeln!(md, "| --- | --- |");
    for i in diff.column_impacts.iter().take(MAX_ROWS) {
        let used_by: Vec<String> = i.downstream.iter().map(|d| format!("`{d}`")).collect();
        let _ = writeln!(
            md,
            "| `{}.{}` | {} |",
            i.model,
            i.column,
            used_by.join(", ")
        );
    }
    if diff.column_impacts.len() > MAX_ROWS {
        let _ = writeln!(md, "\n…and {} more.", diff.column_impacts.len() - MAX_ROWS);
    }
    md.push('\n');
}

fn render_gaps_section(md: &mut String, gaps: &[crate::graph::gaps::LineageGap]) {
    use crate::graph::gaps::GapReason;
    if gaps.is_empty() {
        return;
    }
    let _ = writeln!(
        md,
        "### ⚠️ Lineage may be incomplete
"
    );
    let _ = writeln!(
        md,
        "dbt-lineage reads SQL without running dbt. In these models on the impact path, Jinja \
         decides part of the lineage at render time, or a table function whose output \
         dbt-lineage doesn't know writes the columns, so the impact above may miss some \
         dependencies or columns.\n"
    );
    let _ = writeln!(md, "<details><summary>{} model(s)</summary>\n", gaps.len());
    let _ = writeln!(md, "| Model | Why |");
    let _ = writeln!(md, "| --- | --- |");
    for gap in gaps.iter().take(MAX_ROWS) {
        let why: Vec<String> = gap
            .reasons
            .iter()
            .map(|r| match r {
                GapReason::DynamicRef(call) => {
                    format!("dependency computed at render time: `{}`", escape(call))
                }
                GapReason::GeneratedSql => "columns written by a Jinja loop or macro".to_string(),
                GapReason::DataDependent(call) => {
                    format!("columns depend on warehouse data: `{}`", escape(call))
                }
                GapReason::TableFunction(call) => {
                    format!("columns come from table function `{}`", escape(call))
                }
                GapReason::ComputedInput(call) => {
                    format!("input table computed at run time: `{}`", escape(call))
                }
            })
            .collect();
        let _ = writeln!(md, "| `{}` | {} |", gap.model, why.join("; "));
    }
    if gaps.len() > MAX_ROWS {
        let _ = writeln!(md, "\n…and {} more.", gaps.len() - MAX_ROWS);
    }
    let _ = writeln!(md, "\n</details>\n");
}

fn render_verify_section(md: &mut String, v: &crate::graph::verify::VerifyReport) {
    let _ = writeln!(md, "### Lineage verified against dbt\n");
    if v.found_everything() {
        let _ = writeln!(
            md,
            "✅ All {} dependencies dbt records for {} models were found.",
            v.manifest_edges, v.nodes_compared
        );
    } else {
        let _ = writeln!(
            md,
            "⚠️ Found {} of {} dependencies dbt records ({:.1}%). Missed:\n",
            v.matched_edges,
            v.manifest_edges,
            v.recall()
        );
        let _ = writeln!(md, "| Model | Upstream dbt records |");
        let _ = writeln!(md, "| --- | --- |");
        for e in v.missing.iter().take(MAX_ROWS) {
            let _ = writeln!(md, "| `{}` | `{}` |", e.child, e.parent);
        }
        if v.missing.len() > MAX_ROWS {
            let _ = writeln!(md, "\n…and {} more.", v.missing.len() - MAX_ROWS);
        }
        for id in v.only_in_manifest.iter().take(MAX_ROWS) {
            let _ = writeln!(md, "| `{id}` | (model not found by parsing) |");
        }
    }
    if !v.extra.is_empty() {
        let _ = writeln!(
            md,
            "\n{} more dependencies sit in Jinja branches the current vars switch off; \
             dbt-lineage keeps them so impact analysis doesn't miss them.",
            v.extra.len()
        );
    }
    md.push('\n');
}

fn render_plan_section(md: &mut String, plan: &PlanReport) {
    let _ = writeln!(md, "### Rebuild selector\n");
    if plan.selectors.is_empty() {
        let _ = writeln!(md, "Nothing to rebuild.\n");
        return;
    }
    let _ = writeln!(
        md,
        "```sh\ndbt build -s \"{}\"\n```\n",
        plan.selector_string()
    );
}

fn render_manifest_section(md: &mut String, check: &ManifestCheckReport) {
    let _ = writeln!(md, "### Manifest freshness\n");
    if !check.is_stale {
        let _ = writeln!(md, "`manifest.json` is in sync with the SQL files.\n");
        return;
    }
    let _ = writeln!(
        md,
        "`manifest.json` is **stale**: {} modified, {} missing, {} untracked file(s). Run `dbt compile`.\n",
        check.modified.len(),
        check.missing.len(),
        check.untracked.len()
    );
}

fn render_changed_models_section(
    md: &mut String,
    models: &[crate::graph::pr_checks::ChangedModel],
    unit_tests: &[crate::graph::pr_checks::TouchedUnitTest],
) {
    if models.is_empty() && unit_tests.is_empty() {
        return;
    }
    let _ = writeln!(md, "### Changed models\n");
    render_changed_model_checks(md, models);
    if !unit_tests.is_empty() {
        let _ = writeln!(
            md,
            "Unit tests on or reading changed models; their fixtures or expected rows may need updating:\n"
        );
        for ut in unit_tests.iter().take(MAX_ROWS) {
            let changed: Vec<String> = ut.changed.iter().map(|c| format!("`{c}`")).collect();
            let _ = writeln!(
                md,
                "- `{}` on `{}` (changed: {})",
                ut.name,
                ut.model,
                changed.join(", ")
            );
        }
        if unit_tests.len() > MAX_ROWS {
            let _ = writeln!(md, "- …and {} more", unit_tests.len() - MAX_ROWS);
        }
        md.push('\n');
    }
}

fn render_changed_model_checks(md: &mut String, models: &[crate::graph::pr_checks::ChangedModel]) {
    if models.is_empty() {
        return;
    }
    let failing: Vec<_> = models.iter().filter(|m| !m.missing.is_empty()).collect();
    if failing.is_empty() {
        let _ = writeln!(
            md,
            "✅ All {} added or modified models pass the checks.\n",
            models.len()
        );
        return;
    }
    let _ = writeln!(
        md,
        "**{}** of {} added or modified models are missing something:\n",
        failing.len(),
        models.len()
    );
    let _ = writeln!(md, "| Model | Status | Missing |");
    let _ = writeln!(md, "| --- | --- | --- |");
    for m in failing.iter().take(MAX_ROWS) {
        let _ = writeln!(
            md,
            "| `{}` | {} | {} |",
            m.model,
            m.status.label(),
            m.missing.join(", ")
        );
    }
    if failing.len() > MAX_ROWS {
        let _ = writeln!(md, "\n…and {} more.", failing.len() - MAX_ROWS);
    }
    md.push('\n');
}

fn render_lint_section(
    md: &mut String,
    lint: &LintReport,
    delta: Option<&crate::graph::pr_checks::LintDelta>,
) {
    let _ = writeln!(md, "### Lint\n");
    if let Some(delta) = delta {
        let (new, existing): (Vec<_>, Vec<_>) = lint.findings.iter().partition(|f| delta.is_new(f));
        if new.is_empty() {
            let _ = write!(md, "No new findings in this PR");
        } else {
            let _ = write!(md, "**{}** new in this PR", new.len());
        }
        let _ = writeln!(
            md,
            " · **{}** fixed · {} existing\n",
            delta.fixed.len(),
            existing.len()
        );
        if !new.is_empty() {
            lint_table(md, &new);
            md.push('\n');
        }
        if !delta.fixed.is_empty() {
            let fixed: Vec<_> = delta.fixed.iter().collect();
            let _ = writeln!(md, "<details><summary>Fixed ({})</summary>\n", fixed.len());
            lint_table(md, &fixed);
            let _ = writeln!(md, "\n</details>\n");
        }
        if !existing.is_empty() {
            let _ = writeln!(
                md,
                "<details><summary>Existing findings ({})</summary>\n",
                existing.len()
            );
            lint_table(md, &existing);
            let _ = writeln!(md, "\n</details>\n");
        }
        return;
    }
    if lint.is_clean() {
        let _ = writeln!(md, "No findings.\n");
        return;
    }
    let _ = writeln!(
        md,
        "**{}** error(s) · **{}** warning(s) · **{}** info\n",
        lint.count_by_severity(LintSeverity::Error),
        lint.count_by_severity(LintSeverity::Warning),
        lint.count_by_severity(LintSeverity::Info)
    );
    let findings: Vec<_> = lint.findings.iter().collect();
    let _ = writeln!(md, "<details><summary>Findings</summary>\n");
    lint_table(md, &findings);
    let _ = writeln!(md, "\n</details>\n");
}

/// Findings as a Markdown table, errors first, at most [`MAX_ROWS`] rows.
fn lint_table(md: &mut String, findings: &[&crate::graph::lint::LintFinding]) {
    let mut findings = findings.to_vec();
    findings.sort_by_key(|f| match f.severity {
        LintSeverity::Error => 0,
        LintSeverity::Warning => 1,
        LintSeverity::Info => 2,
    });
    let _ = writeln!(md, "| Severity | Rule | Node | Message |");
    let _ = writeln!(md, "| --- | --- | --- | --- |");
    for f in findings.iter().take(MAX_ROWS) {
        let sev = match f.severity {
            LintSeverity::Error => "error",
            LintSeverity::Warning => "warning",
            LintSeverity::Info => "info",
        };
        let _ = writeln!(
            md,
            "| {sev} | `{}` | `{}` | {} |",
            f.rule,
            f.label,
            escape(&f.message)
        );
    }
    if findings.len() > MAX_ROWS {
        let _ = writeln!(md, "\n…and {} more.", findings.len() - MAX_ROWS);
    }
}

fn render_summary_section(md: &mut String, summary: &SummaryReport) {
    let mut text = Vec::new();
    crate::render::summary::render_summary_text_to_writer(summary, &mut text);
    let text = strip_ansi(&String::from_utf8_lossy(&text));
    let _ = writeln!(md, "<details><summary>Project summary</summary>\n");
    let _ = writeln!(md, "```text\n{}\n```\n", text.trim());
    let _ = writeln!(md, "</details>\n");
}

/// Mermaid flowchart of added/modified nodes plus everything downstream of
/// them in `head`, styled by status. Tests and phantom nodes are left out to
/// keep it readable. `None` when no node in `head` changed.
/// Changed nodes and everything downstream of them in `head`, breadth-first
/// in a stable order (tests and phantom nodes left out).
pub fn impact_scope(diff: &LineageDiff, head: &LineageGraph) -> Vec<NodeIndex> {
    let changed: HashSet<&str> = diff
        .nodes
        .iter()
        .filter(|n| matches!(n.status, DiffStatus::Added | DiffStatus::Modified))
        .map(|n| n.unique_id.as_str())
        .collect();
    let drawable =
        |idx: NodeIndex| !matches!(head[idx].node_type, NodeType::Test | NodeType::Phantom);
    let by_label = |a: &NodeIndex, b: &NodeIndex| head[*a].label.cmp(&head[*b].label);
    let mut seeds: Vec<NodeIndex> = head
        .node_indices()
        .filter(|&i| drawable(i) && changed.contains(head[i].unique_id.as_str()))
        .collect();
    seeds.sort_by(by_label);
    let mut seen: HashSet<NodeIndex> = seeds.iter().copied().collect();
    let mut queue: VecDeque<NodeIndex> = seeds.into_iter().collect();
    let mut order = Vec::new();
    while let Some(idx) = queue.pop_front() {
        order.push(idx);
        let mut next: Vec<NodeIndex> = head
            .neighbors_directed(idx, Direction::Outgoing)
            .filter(|&n| drawable(n) && !seen.contains(&n))
            .collect();
        next.sort_by(by_label);
        next.dedup();
        for n in next {
            if seen.insert(n) {
                queue.push_back(n);
            }
        }
    }
    order
}

pub fn impact_mermaid(diff: &LineageDiff, head: &LineageGraph) -> Option<String> {
    let changed: HashMap<&str, DiffStatus> = diff
        .nodes
        .iter()
        .filter(|n| matches!(n.status, DiffStatus::Added | DiffStatus::Modified))
        .map(|n| (n.unique_id.as_str(), n.status))
        .collect();
    let mut order = impact_scope(diff, head);
    if order.is_empty() {
        return None;
    }
    let total = order.len();
    order.truncate(MAX_DIAGRAM_NODES);
    let ids: HashMap<NodeIndex, usize> = order.iter().enumerate().map(|(i, &n)| (n, i)).collect();

    let mut out = String::from("```mermaid\nflowchart LR\n");
    for (i, &idx) in order.iter().enumerate() {
        let node = &head[idx];
        let class = match changed.get(node.unique_id.as_str()) {
            Some(DiffStatus::Added) => "added",
            Some(_) => "modified",
            None => "impacted",
        };
        let label = node.display_name().replace('"', "#quot;");
        let _ = writeln!(out, "  n{i}[\"{label}\"]:::{class}");
    }
    let mut edges = HashSet::new();
    for &idx in &order {
        for e in head.edges_directed(idx, Direction::Outgoing) {
            if let (Some(&a), Some(&b)) = (ids.get(&idx), ids.get(&e.target())) {
                if edges.insert((a, b)) {
                    let _ = writeln!(out, "  n{a} --> n{b}");
                }
            }
        }
    }
    out.push_str("  classDef added fill:#dafbe1,stroke:#1a7f37,color:#1f2328\n");
    out.push_str("  classDef modified fill:#fff8c5,stroke:#9a6700,color:#1f2328\n");
    out.push_str("  classDef impacted fill:#f6f8fa,stroke:#8c959f,color:#1f2328\n");
    out.push_str("```\n");
    if total > MAX_DIAGRAM_NODES {
        let _ = writeln!(
            out,
            "\nShowing {MAX_DIAGRAM_NODES} of {total} changed and downstream nodes."
        );
    }
    Some(out)
}

/// Keep table cells on one line and stop `|` from splitting columns.
fn escape(s: &str) -> String {
    s.replace('|', "\\|").replace('\n', " ")
}

fn strip_ansi(s: &str) -> String {
    let re = regex::Regex::new(r"\x1b\[[0-9;]*m").unwrap();
    re.replace_all(s, "").into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn verify_report(missed: bool) -> crate::graph::verify::VerifyReport {
        use crate::graph::verify::{EdgeMismatch, VerifyReport};
        VerifyReport {
            nodes_compared: 2,
            manifest_edges: 3,
            parsed_edges: 3,
            matched_edges: if missed { 2 } else { 3 },
            missing: if missed {
                vec![EdgeMismatch {
                    child: "model.fct".into(),
                    parent: "model.stg".into(),
                    file: None,
                }]
            } else {
                vec![]
            },
            ..Default::default()
        }
    }

    #[test]
    fn verify_section_and_fail_on() {
        let ok = CiReport {
            verify: Some(verify_report(false)),
            ..Default::default()
        };
        assert!(render_markdown(&ok)
            .contains("✅ All 3 dependencies dbt records for 2 models were found."));
        assert!(ok.failures(&[FailOn::VerifyMissed]).is_empty());

        let missed = CiReport {
            verify: Some(verify_report(true)),
            ..Default::default()
        };
        let md = render_markdown(&missed);
        assert!(md.contains("Found 2 of 3 dependencies dbt records (66.7%)"));
        assert!(md.contains("| `model.fct` | `model.stg` |"));
        assert_eq!(missed.failures(&[FailOn::VerifyMissed]).len(), 1);
    }

    #[test]
    fn gaps_section_lists_reasons() {
        use crate::graph::gaps::{GapReason, LineageGap};
        let report = CiReport {
            lineage_gaps: vec![LineageGap {
                model: "fct".into(),
                reasons: vec![
                    GapReason::DynamicRef("ref(var('x'))".into()),
                    GapReason::GeneratedSql,
                    GapReason::DataDependent("run_query()".into()),
                    GapReason::TableFunction("cold_start_analogs()".into()),
                ],
            }],
            ..Default::default()
        };
        let md = render_markdown(&report);
        assert!(md.contains("### ⚠️ Lineage may be incomplete"));
        assert!(md.contains(
            "| `fct` | dependency computed at render time: `ref(var('x'))`; columns written by a Jinja loop or macro; columns depend on warehouse data: `run_query()`; columns come from table function `cold_start_analogs()` |"
        ));
        assert!(md.contains("<details><summary>1 model(s)</summary>"));
        assert!(!render_markdown(&CiReport::default()).contains("may be incomplete"));
    }

    #[test]
    fn lint_split_into_new_fixed_existing() {
        use crate::graph::pr_checks::LintDelta;
        let f = |rule: &'static str, label: &str, severity| LintFinding {
            rule,
            severity,
            unique_id: format!("model.{label}"),
            label: label.into(),
            message: "m".into(),
        };
        let report = CiReport {
            lint: Some(LintReport {
                findings: vec![
                    f("undefined-source", "new_err", LintSeverity::Error),
                    f("dead-end-model", "old", LintSeverity::Info),
                ],
            }),
            lint_delta: Some(LintDelta {
                new: [("undefined-source".to_string(), "new_err".to_string())].into(),
                fixed: vec![f("dead-end-model", "gone", LintSeverity::Info)],
            }),
            ..Default::default()
        };
        let md = render_markdown(&report);
        assert!(md.contains("**1** new in this PR · **1** fixed · 1 existing"));
        assert!(md.contains("<details><summary>Fixed (1)</summary>"));
        assert!(md.contains("<details><summary>Existing findings (1)</summary>"));
        // The new finding is in the visible table, before the first <details>.
        let new_at = md.find("`new_err`").unwrap();
        assert!(new_at < md.find("<details>").unwrap());
        assert_eq!(report.failures(&[FailOn::NewLintErrors]).len(), 1);

        let mut clean = report;
        clean.lint_delta = Some(LintDelta::default());
        assert!(render_markdown(&clean).contains("No new findings in this PR"));
        assert!(clean.failures(&[FailOn::NewLintErrors]).is_empty());
        assert_eq!(clean.failures(&[FailOn::LintErrors]).len(), 1);
    }

    #[test]
    fn changed_models_section() {
        use crate::graph::pr_checks::ChangedModel;
        let m = |model: &str, missing: Vec<&'static str>| ChangedModel {
            model: model.into(),
            status: DiffStatus::Added,
            missing,
        };
        let report = CiReport {
            changed_models: vec![m("ok", vec![]), m("bare", vec!["description", "tests"])],
            ..Default::default()
        };
        let md = render_markdown(&report);
        assert!(md.contains("### Changed models"));
        assert!(md.contains("**1** of 2 added or modified models"));
        assert!(md.contains("| `bare` | added | description, tests |"));
        assert_eq!(report.failures(&[FailOn::ChangedModels]).len(), 1);

        let all_ok = CiReport {
            changed_models: vec![m("ok", vec![])],
            ..Default::default()
        };
        assert!(render_markdown(&all_ok).contains("✅ All 1 added or modified models pass"));
        assert!(all_ok.failures(&[FailOn::ChangedModels]).is_empty());
    }

    #[test]
    fn touched_unit_tests_are_listed() {
        use crate::graph::pr_checks::TouchedUnitTest;
        let report = CiReport {
            unit_tests: vec![TouchedUnitTest {
                name: "ut_m".into(),
                model: "m".into(),
                changed: vec!["upstream".into()],
            }],
            ..Default::default()
        };
        let md = render_markdown(&report);
        assert!(md.contains("### Changed models"));
        assert!(md.contains("- `ut_m` on `m` (changed: `upstream`)"));
    }

    #[test]
    fn hidden_sections_are_left_out_but_still_fail() {
        use crate::graph::gaps::{GapReason, LineageGap};
        let mut report = CiReport {
            lineage_gaps: vec![LineageGap {
                model: "fct".into(),
                reasons: vec![GapReason::GeneratedSql],
            }],
            lint: Some(LintReport {
                findings: vec![LintFinding {
                    rule: "circular-ref",
                    severity: LintSeverity::Error,
                    unique_id: String::new(),
                    label: String::new(),
                    message: "cycle".into(),
                }],
            }),
            ..Default::default()
        };
        let md = render_markdown(&report);
        assert!(md.contains("may be incomplete") && md.contains("### Lint"));

        report.hidden = vec![ReportSection::Gaps, ReportSection::Lint];
        let md = render_markdown(&report);
        assert!(!md.contains("may be incomplete"));
        assert!(!md.contains("### Lint"));
        assert_eq!(report.failures(&[FailOn::LintErrors]).len(), 1);
    }
    use crate::graph::diff::{DiffNode, DiffSummary};
    use crate::graph::lint::LintFinding;

    fn env(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn detects_platforms() {
        assert_eq!(
            Platform::detect(&env(&[("GITHUB_ACTIONS", "true")])),
            Platform::GitHub
        );
        assert_eq!(
            Platform::detect(&env(&[("GITLAB_CI", "true")])),
            Platform::GitLab
        );
        assert_eq!(
            Platform::detect(&env(&[("BITBUCKET_BUILD_NUMBER", "7")])),
            Platform::Bitbucket
        );
        assert_eq!(
            Platform::detect(&env(&[("TF_BUILD", "True")])),
            Platform::AzureDevOps
        );
        assert_eq!(Platform::detect(&env(&[])), Platform::Unknown);
        assert_eq!(
            Platform::detect(&env(&[("GITHUB_ACTIONS", "")])),
            Platform::Unknown
        );
    }

    #[test]
    fn target_branch_per_platform() {
        let e = env(&[
            ("GITHUB_BASE_REF", "main"),
            ("CI_MERGE_REQUEST_TARGET_BRANCH_NAME", "develop"),
            ("BITBUCKET_PR_DESTINATION_BRANCH", "master"),
            ("SYSTEM_PULLREQUEST_TARGETBRANCH", "refs/heads/release"),
        ]);
        assert_eq!(Platform::GitHub.target_branch(&e).as_deref(), Some("main"));
        assert_eq!(
            Platform::GitLab.target_branch(&e).as_deref(),
            Some("develop")
        );
        assert_eq!(
            Platform::Bitbucket.target_branch(&e).as_deref(),
            Some("master")
        );
        assert_eq!(
            Platform::AzureDevOps.target_branch(&e).as_deref(),
            Some("release")
        );
        assert_eq!(Platform::Unknown.target_branch(&e), None);
        // Push builds on GitHub set GITHUB_BASE_REF to an empty string.
        assert_eq!(
            Platform::GitHub.target_branch(&env(&[("GITHUB_BASE_REF", "")])),
            None
        );
    }

    fn lint_with(sev: LintSeverity) -> LintReport {
        LintReport {
            findings: vec![LintFinding {
                rule: "dead-end-model",
                severity: sev,
                unique_id: "model.p.a".into(),
                label: "a".into(),
                message: "no | consumers".into(),
            }],
        }
    }

    fn plan(selectors: &[&str]) -> PlanReport {
        PlanReport {
            base_ref: "main".into(),
            head_ref: "feature".into(),
            selectors: selectors.iter().map(|s| s.to_string()).collect(),
            affected_count: selectors.len(),
        }
    }

    #[test]
    fn failures_respect_fail_on() {
        let report = CiReport {
            lint: Some(lint_with(LintSeverity::Error)),
            plan: Some(plan(&[])),
            ..Default::default()
        };
        assert!(report.failures(&[]).is_empty());
        assert_eq!(report.failures(&[FailOn::LintErrors]).len(), 1);
        assert_eq!(
            report
                .failures(&[FailOn::LintErrors, FailOn::PlanEmpty])
                .len(),
            2
        );
        // Not computed → not a failure.
        assert!(report.failures(&[FailOn::ManifestStale]).is_empty());

        let warn_only = CiReport {
            lint: Some(lint_with(LintSeverity::Warning)),
            plan: Some(plan(&["+a"])),
            ..Default::default()
        };
        assert!(warn_only
            .failures(&[FailOn::LintErrors, FailOn::PlanEmpty])
            .is_empty());
    }

    #[test]
    fn markdown_contains_sections_and_marker() {
        let report = CiReport {
            diff: Some(LineageDiff {
                base_ref: "origin/main".into(),
                head_ref: "HEAD".into(),
                summary: DiffSummary {
                    nodes_added: 1,
                    ..Default::default()
                },
                nodes: vec![DiffNode {
                    unique_id: "model.p.new".into(),
                    label: "new".into(),
                    node_type: "model".into(),
                    status: DiffStatus::Added,
                    changes: vec![],
                }],
                edges: vec![],
                column_impacts: vec![],
                breaking_changes: vec![],
            }),
            plan: Some(plan(&["+new"])),
            lint: Some(lint_with(LintSeverity::Warning)),
            errors: vec![SectionError {
                section: "summary",
                message: "boom".into(),
            }],
            ..Default::default()
        };
        let md = render_markdown(&report);
        assert!(md.starts_with(COMMENT_MARKER));
        assert!(md.contains("### Changes vs. `origin/main`"));
        assert!(md.contains("| added | `new` | model |"));
        assert!(md.contains("dbt build -s \"+new\""));
        assert!(md.contains("no \\| consumers"));
        assert!(md.contains("- **summary**: boom"));
        assert_eq!(report.selector(), "+new");
    }

    #[test]
    fn impact_mermaid_draws_changed_and_downstream() {
        use crate::graph::types::{EdgeData, EdgeType, NodeData};
        let node = |id: &str, label: &str, node_type| NodeData {
            unique_id: id.into(),
            label: label.into(),
            node_type,
            file_path: None,
            description: None,
            materialization: None,
            tags: vec![],
            columns: vec![],
        };
        let mut g = LineageGraph::new();
        let stg = g.add_node(node("model.stg", "stg", NodeType::Model));
        let mart = g.add_node(node("model.mart", "mart", NodeType::Model));
        let test = g.add_node(node("test.t", "t", NodeType::Test));
        let other = g.add_node(node("model.other", "other", NodeType::Model));
        let edge = |edge_type| EdgeData { edge_type };
        g.add_edge(stg, mart, edge(EdgeType::Ref));
        g.add_edge(stg, test, edge(EdgeType::Test));
        g.add_edge(other, mart, edge(EdgeType::Ref));

        let diff = LineageDiff {
            base_ref: "main".into(),
            head_ref: "HEAD".into(),
            summary: DiffSummary {
                nodes_modified: 1,
                ..Default::default()
            },
            nodes: vec![DiffNode {
                unique_id: "model.stg".into(),
                label: "stg".into(),
                node_type: "model".into(),
                status: DiffStatus::Modified,
                changes: vec!["SQL changed".into()],
            }],
            edges: vec![],
            column_impacts: vec![],
            breaking_changes: vec![],
        };
        let md = impact_mermaid(&diff, &g).unwrap();
        assert!(md.starts_with("```mermaid\nflowchart LR\n"));
        assert!(md.contains("n0[\"stg\"]:::modified"));
        assert!(md.contains("n1[\"mart\"]:::impacted"));
        assert!(md.contains("n0 --> n1"));
        // Tests and unrelated upstream nodes are not drawn.
        assert!(!md.contains("\"t\""));
        assert!(!md.contains("other"));

        let unchanged = LineageDiff {
            nodes: vec![],
            ..diff
        };
        assert!(impact_mermaid(&unchanged, &g).is_none());
    }

    #[test]
    fn markdown_empty_diff_and_plan() {
        let report = CiReport {
            diff: Some(LineageDiff {
                base_ref: "main".into(),
                head_ref: "HEAD".into(),
                summary: DiffSummary::default(),
                nodes: vec![],
                edges: vec![],
                column_impacts: vec![],
                breaking_changes: vec![],
            }),
            plan: Some(plan(&[])),
            lint: Some(LintReport { findings: vec![] }),
            ..Default::default()
        };
        let md = render_markdown(&report);
        assert!(md.contains("No lineage changes."));
        assert!(md.contains("Nothing to rebuild."));
        assert!(md.contains("No findings."));
    }
}
