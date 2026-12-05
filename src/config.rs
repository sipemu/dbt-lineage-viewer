//! Project settings from `dbt-lineage.yml` next to `dbt_project.yml`.
//!
//! ```yaml
//! lint:
//!   disable: [dead-end-model]
//!   enable: [source-outside-staging, model-fanout]
//!   max_fanout: 5
//!   layer_prefixes: {staging: stg_, intermediate: int_}
//! ci:
//!   hide_sections: [gaps]
//! ```
//!
//! Command-line flags apply on top: `--disable`/`--enable` after the file's
//! lists, `--hide-sections` in addition to the file's.

use std::collections::BTreeMap;
use std::path::Path;

use anyhow::{Context, Result};
use serde::Deserialize;

use crate::ci::ReportSection;
use crate::graph::lint::LintConfig;

/// File names looked up in the project directory, in order.
pub const FILE_NAMES: &[&str] = &["dbt-lineage.yml", "dbt-lineage.yaml"];

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub lint: LintSettings,
    #[serde(default)]
    pub ci: CiSettings,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LintSettings {
    #[serde(default)]
    pub disable: Vec<String>,
    #[serde(default)]
    pub enable: Vec<String>,
    pub max_fanout: Option<usize>,
    /// Folder name → model-name prefix; replaces the default map.
    pub layer_prefixes: Option<BTreeMap<String, String>>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CiSettings {
    #[serde(default)]
    pub hide_sections: Vec<String>,
}

impl Config {
    /// Read the config of the project at `project_dir`; none is an empty config.
    pub fn load(project_dir: &Path) -> Result<Self> {
        for name in FILE_NAMES {
            let path = project_dir.join(name);
            if path.is_file() {
                let text = std::fs::read_to_string(&path)
                    .with_context(|| format!("cannot read {}", path.display()))?;
                return Self::parse(&text).with_context(|| format!("invalid {}", path.display()));
            }
        }
        Ok(Self::default())
    }

    pub fn parse(text: &str) -> Result<Self> {
        if text.trim().is_empty() {
            return Ok(Self::default());
        }
        Ok(serde_yaml::from_str(text)?)
    }

    /// Lint settings from the file, then the command line's `disable`/`enable`.
    pub fn lint_config<S: AsRef<str>>(&self, disable: &[S], enable: &[S]) -> Result<LintConfig> {
        let mut config = LintConfig::default();
        let l = &self.lint;
        config.enable(&l.enable).map_err(anyhow::Error::msg)?;
        config.disable(&l.disable).map_err(anyhow::Error::msg)?;
        if let Some(n) = l.max_fanout {
            config.max_fanout = n;
        }
        if let Some(prefixes) = &l.layer_prefixes {
            config.layer_prefixes = prefixes.clone().into_iter().collect();
        }
        config.enable(enable).map_err(anyhow::Error::msg)?;
        config.disable(disable).map_err(anyhow::Error::msg)?;
        Ok(config)
    }

    /// Sections hidden by the file plus `extra` from the command line.
    pub fn hidden_sections(&self, extra: &[ReportSection]) -> Result<Vec<ReportSection>> {
        use clap::ValueEnum;
        let mut out = Vec::new();
        for name in &self.ci.hide_sections {
            out.push(
                ReportSection::from_str(name.trim(), true)
                    .map_err(|_| anyhow::anyhow!("unknown report section: {name}"))?,
            );
        }
        out.extend_from_slice(extra);
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_then_command_line() {
        let c = Config::parse(
            "lint:\n  disable: [dead-end-model]\n  enable: [model-fanout, root-model]\n  max_fanout: 5\nci:\n  hide_sections: [gaps]\n",
        )
        .unwrap();
        let lint = c.lint_config(&["root-model"], &["dead-end-model"]).unwrap();
        assert!(lint.is_on("model-fanout"));
        assert!(!lint.is_on("root-model"));
        assert!(lint.is_on("dead-end-model"));
        assert_eq!(lint.max_fanout, 5);
        assert_eq!(
            c.hidden_sections(&[ReportSection::Lint]).unwrap(),
            vec![ReportSection::Gaps, ReportSection::Lint]
        );
    }

    #[test]
    fn typos_are_errors() {
        assert!(Config::parse("lint:\n  disabled: [x]\n").is_err());
        let c = Config::parse("lint:\n  disable: [nope]\n").unwrap();
        assert!(c.lint_config::<&str>(&[], &[]).is_err());
        assert!(Config::parse("").unwrap().lint.disable.is_empty());
    }

    #[test]
    fn missing_file_is_empty() {
        let dir = tempfile::tempdir().unwrap();
        assert!(Config::load(dir.path())
            .unwrap()
            .ci
            .hide_sections
            .is_empty());
    }
}
