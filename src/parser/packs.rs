//! Packs of table-function definitions (docs/TABLE_FUNCTIONS.md): which
//! relation a function reads and which columns it returns, for a family of
//! extensions. The packs in src/packs/ are compiled in but apply only to
//! projects that use them: detected from the dbt profile (a DuckDB target
//! loading the extensions) or `dbt_project.yml` hooks, or listed in
//! `dbt-lineage.yml`, which can also declare a project's own functions:
//!
//! ```yaml
//! table_functions:
//!   packs: [anofox_forecast]          # instead of detection; [] for none
//!   functions:
//!     - names: [my_scores]
//!       output: [input, {computed: [score], from: [1]}]
//! ```

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use serde::Deserialize;

use super::table_functions::{ArgRef, Out, Src, TableFunction, TableFunctions};

/// The packs compiled into dbt-lineage.
const BUILTIN: &[&str] = &[
    include_str!("../packs/anofox_forecast.yml"),
    include_str!("../packs/anofox_statistics.yml"),
    include_str!("../packs/anofox_tabular.yml"),
    include_str!("../packs/anofox_similarity.yml"),
    include_str!("../packs/anofox_optimize.yml"),
    include_str!("../packs/anofox_scenario.yml"),
    include_str!("../packs/duckdb.yml"),
];

/// A pack file.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pack {
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub detect: Detect,
    /// Name prefixes the functions are also registered under, and what they
    /// stand for: `{anofox_fcst_: ""}`, `{anofox_optimize_: opt_}`.
    #[serde(default)]
    pub aliases: BTreeMap<String, String>,
    pub functions: Vec<FunctionDef>,
}

/// When a pack applies without being listed in `dbt-lineage.yml`.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Detect {
    /// dbt adapter type of a target in the project's profile (`duckdb`).
    pub adapter: Option<String>,
    /// Extensions, one of which the target loads (its `extensions:`, or a
    /// `LOAD` / `INSTALL` in a `dbt_project.yml` hook). Empty: the adapter is
    /// enough.
    #[serde(default)]
    pub extensions: Vec<String>,
}

/// Functions sharing one output shape.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FunctionDef {
    pub names: Vec<String>,
    /// Arguments naming the relations read, by position or name; column
    /// arguments and `input` refer to the first.
    #[serde(default = "first_argument")]
    pub tables: Vec<ArgDef>,
    /// The table a named table argument reads when it is left out:
    /// `{bom_table: bom_items}`.
    #[serde(default)]
    pub defaults: BTreeMap<String, String>,
    /// This form applies to calls with these named arguments (a batch form
    /// with another output); forms without `when` apply otherwise.
    #[serde(default)]
    pub when: Vec<String>,
    /// The columns returned; without it, column lineage stops at the call.
    pub output: Option<Vec<OutDef>>,
    /// Tables the function reads without being told, by name.
    #[serde(default)]
    pub reads: Vec<String>,
    /// Built by the fixture in CI (false: missing from the builds CI installs).
    #[serde(default = "yes")]
    pub ci: bool,
}

fn first_argument() -> Vec<ArgDef> {
    vec![ArgDef::Pos(0)]
}

fn yes() -> bool {
    true
}

/// An argument by position (`1`) or name (`group_col`).
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum ArgDef {
    Pos(usize),
    Named(String),
}

impl ArgDef {
    fn to_ref(&self) -> ArgRef {
        match self {
            ArgDef::Pos(i) => ArgRef::Pos(*i),
            ArgDef::Named(n) => ArgRef::Named(n.to_lowercase()),
        }
    }
}

/// `bom_table.parent_id`: a column of the table an argument names.
fn column_src(spec: &str) -> Result<Src> {
    let (table, col) = spec
        .split_once('.')
        .with_context(|| format!("`{spec}`: a column is `<table argument>.<column>`"))?;
    let table = match table.parse::<usize>() {
        Ok(i) => ArgRef::Pos(i),
        Err(_) => ArgRef::Named(table.to_lowercase()),
    };
    Ok(Src::Column(table, col.to_lowercase()))
}

/// One entry of `output`: `input`, `{arg: 1}`, `{as: ds, arg: 2}`,
/// `{as: parent_id, column: header_table.parent_material_id}` or
/// `{computed: [yhat], from: [3], columns: [bom_table.child_id]}`.
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum OutDef {
    Keyword(String),
    Spec(OutSpec),
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OutSpec {
    arg: Option<ArgDef>,
    #[serde(rename = "as")]
    rename: Option<String>,
    column: Option<String>,
    computed: Option<Vec<String>>,
    #[serde(default)]
    from: Vec<ArgDef>,
    #[serde(default)]
    columns: Vec<String>,
}

impl OutDef {
    fn to_out(&self) -> Result<Out> {
        const SHAPES: &str = "an output is `input`, {arg: A}, {as: NAME, arg: A}, {as: NAME, column: T.C} or {computed: [...], from: [...], columns: [T.C, ...]}";
        match self {
            OutDef::Keyword(k) if k == "input" => Ok(Out::Input),
            OutDef::Keyword(k) => bail!("unknown output `{k}` (expected `input`)"),
            OutDef::Spec(s) => {
                let plain = s.from.is_empty() && s.columns.is_empty();
                match (&s.arg, &s.rename, &s.column, &s.computed) {
                    (Some(a), None, None, None) if plain => Ok(Out::Arg(a.to_ref())),
                    (Some(a), Some(to), None, None) if plain => {
                        Ok(Out::Renamed(to.to_lowercase(), Src::Arg(a.to_ref())))
                    }
                    (None, Some(to), Some(c), None) if plain => {
                        Ok(Out::Renamed(to.to_lowercase(), column_src(c)?))
                    }
                    (None, None, None, Some(cols)) => Ok(Out::Computed(
                        cols.iter().map(|c| c.to_lowercase()).collect(),
                        s.from
                            .iter()
                            .map(|a| Ok(Src::Arg(a.to_ref())))
                            .chain(s.columns.iter().map(|c| column_src(c)))
                            .collect::<Result<_>>()?,
                    )),
                    _ => bail!(SHAPES),
                }
            }
        }
    }
}

impl FunctionDef {
    /// One [`TableFunction`] per name.
    pub fn to_functions(&self) -> Result<Vec<TableFunction>> {
        if self.output.is_none() && self.reads.is_empty() && self.defaults.is_empty() {
            bail!(
                "{}: give `output`, `reads` (or `defaults`) or both",
                self.names.join(", ")
            );
        }
        let tables: Vec<ArgRef> = self.tables.iter().map(ArgDef::to_ref).collect();
        for p in self.defaults.keys() {
            if !tables.contains(&ArgRef::Named(p.to_lowercase())) {
                bail!(
                    "{}: default for `{p}`, which isn't in `tables`",
                    self.names.join(", ")
                );
            }
        }
        let output = self
            .output
            .as_ref()
            .map(|o| o.iter().map(OutDef::to_out).collect::<Result<Vec<_>>>())
            .transpose()
            .with_context(|| format!("in {}", self.names.join(", ")))?;
        Ok(self
            .names
            .iter()
            .map(|n| TableFunction {
                name: n.to_lowercase(),
                tables: tables.clone(),
                defaults: self
                    .defaults
                    .iter()
                    .map(|(p, d)| (p.to_lowercase(), d.to_lowercase()))
                    .collect(),
                when: self.when.iter().map(|w| w.to_lowercase()).collect(),
                output: output.clone(),
                reads: self.reads.iter().map(|r| r.to_lowercase()).collect(),
            })
            .collect())
    }
}

impl Pack {
    pub fn parse(text: &str) -> Result<Self> {
        let pack: Self = serde_yaml::from_str(text)?;
        for f in &pack.functions {
            f.to_functions()?;
        }
        Ok(pack)
    }
}

/// The packs compiled into dbt-lineage.
pub fn builtin() -> Vec<Pack> {
    BUILTIN
        .iter()
        .map(|text| Pack::parse(text).expect("built-in pack is valid"))
        .collect()
}

/// Names of the built-in packs.
pub fn builtin_names() -> Vec<String> {
    builtin().into_iter().map(|p| p.name).collect()
}

/// `table_functions` in `dbt-lineage.yml`.
#[derive(Debug, Default, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    /// Packs to use instead of detecting them; `[]` for none.
    pub packs: Option<Vec<String>>,
    /// The project's own functions.
    #[serde(default)]
    pub functions: Vec<FunctionDef>,
}

impl Settings {
    pub fn validate(&self) -> Result<()> {
        let known = builtin_names();
        for p in self.packs.iter().flatten() {
            if !known.contains(p) {
                bail!(
                    "unknown table-function pack: {p} (available: {})",
                    known.join(", ")
                );
            }
        }
        for f in &self.functions {
            f.to_functions()?;
        }
        Ok(())
    }
}

/// What the project's dbt profile and hooks say about its warehouse.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Environment {
    /// Adapter types of the profile's targets.
    pub adapters: Vec<String>,
    /// Extensions the targets load, lowercased.
    pub extensions: Vec<String>,
    /// `dbt_project.yml`, lowercased, for `LOAD x` / `INSTALL x` in hooks.
    project_text: String,
}

impl Environment {
    /// Read `profiles.yml` (`$DBT_PROFILES_DIR`, the project directory, then
    /// `~/.dbt`) for the profile `dbt_project.yml` names.
    pub fn of_project(project_dir: &Path) -> Self {
        let project_text =
            std::fs::read_to_string(project_dir.join("dbt_project.yml")).unwrap_or_default();
        let profile = serde_yaml::from_str::<serde_yaml::Value>(&project_text)
            .ok()
            .and_then(|v| v.get("profile")?.as_str().map(str::to_string));
        let project_text = project_text.to_lowercase();
        let mut dirs: Vec<PathBuf> = Vec::new();
        if let Ok(d) = std::env::var("DBT_PROFILES_DIR") {
            dirs.push(d.into());
        }
        dirs.push(project_dir.to_path_buf());
        if let Some(home) = std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE")) {
            dirs.push(PathBuf::from(home).join(".dbt"));
        }
        let profiles = dirs
            .iter()
            .find_map(|d| std::fs::read_to_string(d.join("profiles.yml")).ok())
            .and_then(|t| serde_yaml::from_str::<serde_yaml::Value>(&t).ok());
        let mut env = Self::from_profiles(profiles.as_ref(), profile.as_deref());
        env.project_text = project_text;
        env
    }

    /// Adapters and extensions of `profile` in a parsed `profiles.yml` (every
    /// profile when the project names none).
    pub fn from_profiles(profiles: Option<&serde_yaml::Value>, profile: Option<&str>) -> Self {
        let mut env = Self::default();
        let Some(serde_yaml::Value::Mapping(all)) = profiles else {
            return env;
        };
        for (name, p) in all {
            if profile.is_some_and(|want| name.as_str() != Some(want)) {
                continue;
            }
            let Some(serde_yaml::Value::Mapping(outputs)) = p.get("outputs") else {
                continue;
            };
            for target in outputs.values() {
                if let Some(t) = target.get("type").and_then(|t| t.as_str()) {
                    let t = t.to_lowercase();
                    if !env.adapters.contains(&t) {
                        env.adapters.push(t);
                    }
                }
                for e in target
                    .get("extensions")
                    .and_then(|e| e.as_sequence())
                    .into_iter()
                    .flatten()
                {
                    // `- httpfs` or `- {name: anofox_forecast, repo: community}`
                    let name = e.as_str().or_else(|| e.get("name")?.as_str());
                    if let Some(n) = name.map(str::to_lowercase) {
                        if !env.extensions.contains(&n) {
                            env.extensions.push(n);
                        }
                    }
                }
            }
        }
        env
    }

    fn loads(&self, extension: &str) -> bool {
        let e = extension.to_lowercase();
        self.extensions.contains(&e)
            || ["load", "install"].iter().any(|verb| {
                self.project_text
                    .split(|c: char| !(c.is_alphanumeric() || c == '_'))
                    .collect::<Vec<_>>()
                    .windows(2)
                    .any(|w| w[0] == *verb && w[1] == e)
            })
    }

    /// Whether `pack` applies to this environment.
    pub fn uses(&self, pack: &Pack) -> bool {
        let adapter = pack
            .detect
            .adapter
            .as_ref()
            .is_none_or(|a| self.adapters.contains(&a.to_lowercase()));
        let extension = pack.detect.extensions.is_empty()
            || pack.detect.extensions.iter().any(|e| self.loads(e));
        // A pack without any detection rule is only used when listed.
        let has_rule = pack.detect.adapter.is_some() || !pack.detect.extensions.is_empty();
        has_rule && adapter && extension
    }
}

/// The table functions of the project at `project_dir`: the packs its
/// `dbt-lineage.yml` lists (else those its profile uses) and its own. A broken
/// config falls back to detection; commands that read the config report it.
pub fn for_project(project_dir: &Path) -> TableFunctions {
    let settings = crate::config::Config::load(project_dir)
        .map(|c| c.table_functions)
        .unwrap_or_default();
    let env = Environment::of_project(project_dir);
    resolve(&settings, &env)
}

/// [`for_project`] given the settings and environment.
pub fn resolve(settings: &Settings, env: &Environment) -> TableFunctions {
    let mut out = TableFunctions::default();
    for pack in builtin() {
        let on = match &settings.packs {
            Some(listed) => listed.contains(&pack.name),
            None => env.uses(&pack),
        };
        if on {
            out.add_pack(&pack);
        }
    }
    for f in &settings.functions {
        if let Ok(fs) = f.to_functions() {
            out.extend(fs);
        }
    }
    out
}

/// Every built-in pack, as if a project used all of them (tests, docs).
pub fn all_builtin() -> TableFunctions {
    let mut out = TableFunctions::default();
    for pack in builtin() {
        out.add_pack(&pack);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env(adapter: &str, extensions: &[&str]) -> Environment {
        Environment {
            adapters: vec![adapter.into()],
            extensions: extensions.iter().map(|e| e.to_string()).collect(),
            project_text: String::new(),
        }
    }

    fn knows(f: &TableFunctions, name: &str) -> bool {
        f.get(name).is_some()
    }

    #[test]
    fn builtin_packs_parse_with_unique_names() {
        let mut names: Vec<String> = all_builtin().names().map(str::to_string).collect();
        let n = names.len();
        names.sort();
        names.dedup();
        assert_eq!(names.len(), n);
        assert!(n > 40);
    }

    #[test]
    fn packs_apply_where_the_profile_loads_them() {
        let none = Settings::default();
        let pg = resolve(&none, &env("postgres", &[]));
        assert!(!knows(&pg, "ts_forecast_by") && !knows(&pg, "query_table"));
        let plain_duckdb = resolve(&none, &env("duckdb", &["httpfs"]));
        assert!(knows(&plain_duckdb, "query_table") && !knows(&plain_duckdb, "ts_forecast_by"));
        let anofox = resolve(&none, &env("duckdb", &["anofox_forecast"]));
        assert!(knows(&anofox, "ts_forecast_by") && knows(&anofox, "anofox_fcst_ts_forecast_by"));
        // A hook loading the extension counts too.
        let mut hooked = env("duckdb", &[]);
        hooked.project_text = "on-run-start:\n  - \"load anofox_statistics\"".into();
        assert!(knows(&resolve(&none, &hooked), "ols_fit_predict_by"));
    }

    #[test]
    fn config_lists_packs_and_adds_functions() {
        let settings: Settings = serde_yaml::from_str(
            "packs: [anofox_forecast]\nfunctions:\n  - names: [My_Scores]\n    output: [input, {computed: [score], from: [1]}]",
        )
        .unwrap();
        settings.validate().unwrap();
        let f = resolve(&settings, &env("postgres", &[]));
        assert!(knows(&f, "ts_forecast_by") && knows(&f, "my_scores"));
        assert!(!knows(&f, "query_table"));
        let off = resolve(
            &Settings {
                packs: Some(vec![]),
                ..Default::default()
            },
            &env("duckdb", &["anofox_forecast"]),
        );
        assert!(off.is_empty());
    }

    #[test]
    fn functions_may_declare_only_what_they_read() {
        let settings: Settings = serde_yaml::from_str(
            "functions:\n  - names: [cold_start_analogs]\n    tables: []\n    reads: [BOM_Items, goods_movements]",
        )
        .unwrap();
        settings.validate().unwrap();
        let f = resolve(&settings, &env("duckdb", &[]));
        let analogs = &f.get("cold_start_analogs").unwrap()[0];
        assert_eq!(analogs.reads, ["bom_items", "goods_movements"]);
        assert!(analogs.output.is_none() && analogs.tables.is_empty());
        let neither: Settings = serde_yaml::from_str("functions:\n  - names: [f]").unwrap();
        assert!(neither
            .validate()
            .unwrap_err()
            .to_string()
            .contains("give `output`, `reads` (or `defaults`) or both"));
    }

    #[test]
    fn invalid_settings_are_errors() {
        let bad_pack: Settings = serde_yaml::from_str("packs: [nope]").unwrap();
        assert!(bad_pack
            .validate()
            .unwrap_err()
            .to_string()
            .contains("available: anofox"));
        let bad_out: Settings = serde_yaml::from_str(
            "functions:\n  - names: [f]\n    output: [{arg: 1, computed: [x]}]",
        )
        .unwrap();
        assert!(bad_out.validate().is_err());
    }

    #[test]
    fn profiles_give_adapters_and_extensions() {
        let profiles: serde_yaml::Value = serde_yaml::from_str(
            "p:\n  outputs:\n    dev:\n      type: duckdb\n      extensions:\n        - httpfs\n        - {name: anofox_forecast, repo: community}\n\
             other:\n  outputs:\n    prod: {type: snowflake}",
        )
        .unwrap();
        let env = Environment::from_profiles(Some(&profiles), Some("p"));
        assert_eq!(env.adapters, ["duckdb"]);
        assert_eq!(env.extensions, ["httpfs", "anofox_forecast"]);
        let all = Environment::from_profiles(Some(&profiles), None);
        assert_eq!(all.adapters, ["duckdb", "snowflake"]);
    }
}
