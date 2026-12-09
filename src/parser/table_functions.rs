//! Table functions that read a relation named in their arguments, as DuckDB
//! extensions do: `select * from ts_forecast_by('weekly_sales', material,
//! week, qty, 'AutoETS', 13, '1w', MAP{})`. dbt only sees such a dependency
//! through `ref()` (in the string, or a `-- depends_on:` comment), so these
//! calls hide lineage twice: the model may build before its input, and
//! column lineage stops at the call.
//!
//! [`lookup`] knows the output columns of the anofox extensions' table
//! functions (anofox_forecast, anofox_statistics, anofox_tabular) and DuckDB's
//! `query_table`, measured with DuckDB 1.5: scripts/accuracy-duckdb-ext
//! builds a model per function with dbt and the community builds and checks
//! them, except [`NOT_IN_COMMUNITY_BUILDS`].
//! [`scan`] lists the relations a model names without `ref()` / `source()`.

use std::collections::HashSet;
use std::ops::ControlFlow;

use sqlparser::ast::{
    Expr, FunctionArg, FunctionArgExpr, ObjectName, Query, TableFactor, Value, Visit, Visitor,
};

/// How output columns come from a table function's arguments.
#[derive(Debug, Clone, Copy)]
pub enum Out {
    /// The columns an argument names, under their own names (group keys).
    Arg(usize),
    /// A column with a fixed name holding the column an argument names
    /// (`ds` for the date column of `ts_forecast_by`).
    Renamed(&'static str, usize),
    /// Columns computed from the columns the arguments name.
    Computed(&'static [&'static str], &'static [usize]),
    /// Every column of the input relation, unchanged.
    Input,
}

/// A table function and the shape of its output.
#[derive(Debug)]
pub struct TableFunction {
    pub name: &'static str,
    /// Arguments naming the relations it reads. Column arguments and
    /// [`Out::Input`] refer to the first.
    pub tables: &'static [usize],
    pub output: &'static [Out],
}

const FORECAST_STEP: Out = Out::Computed(&["forecast_step"], &[]);
const MODEL_NAME: Out = Out::Computed(&["model_name"], &[]);
const INTERVAL: &[&str] = &["yhat", "yhat_lower", "yhat_upper"];
const IS_TRAINING: Out = Out::Computed(&["is_training"], &[]);

const TS_STATS: &[&str] = &[
    "length",
    "n_nulls",
    "n_nan",
    "n_zeros",
    "n_positive",
    "n_negative",
    "n_unique_values",
    "is_constant",
    "n_zeros_start",
    "n_zeros_end",
    "plateau_size",
    "plateau_size_nonzero",
    "mean",
    "median",
    "std_dev",
    "variance",
    "min",
    "max",
    "range",
    "sum",
    "skewness",
    "kurtosis",
    "tail_index",
    "bimodality_coef",
    "trimmed_mean",
    "coef_variation",
    "q1",
    "q3",
    "iqr",
    "autocorr_lag1",
    "trend_strength",
    "seasonality_strength",
    "entropy",
    "stability",
    "expected_length",
    "n_gaps",
];

const AID: &[&str] = &[
    "demand_type",
    "is_intermittent",
    "distribution",
    "mean",
    "variance",
    "zero_proportion",
    "n_observations",
    "has_stockouts",
    "is_new_product",
    "is_obsolete_product",
    "stockout_count",
    "new_product_count",
    "obsolete_product_count",
    "high_outlier_count",
    "low_outlier_count",
];

/// `<model>_fit_predict_by(source, group_col, y_col, x_cols, options)`: the
/// input rows with the model's prediction.
const fn fit_predict(name: &'static str, interval: bool) -> TableFunction {
    TableFunction {
        name,
        tables: &[0],
        output: if interval {
            &[Out::Input, Out::Computed(INTERVAL, &[2, 3]), IS_TRAINING]
        } else {
            &[Out::Input, Out::Computed(&["yhat"], &[2, 3]), IS_TRAINING]
        },
    }
}

/// `ts_<check>_by(source, group_col, date_col, value_col)` that keeps every
/// input column (drops rows or series).
const fn keeps_input(name: &'static str) -> TableFunction {
    TableFunction {
        name,
        tables: &[0],
        output: &[Out::Input],
    }
}

/// `ts_fill_nulls_<how>_by(source, group_col, date_col, value_col)`.
const fn fill_nulls(name: &'static str) -> TableFunction {
    TableFunction {
        name,
        tables: &[0],
        output: &[Out::Input, Out::Computed(&["filled_value"], &[3])],
    }
}

pub static REGISTRY: &[TableFunction] = &[
    // DuckDB
    keeps_input("query_table"),
    // anofox_forecast
    TableFunction {
        name: "ts_forecast_by",
        tables: &[0],
        output: &[
            Out::Arg(1),
            FORECAST_STEP,
            Out::Renamed("ds", 2),
            Out::Computed(INTERVAL, &[3]),
            MODEL_NAME,
        ],
    },
    TableFunction {
        name: "ts_forecast_ensemble_by",
        tables: &[0],
        output: &[
            Out::Arg(1),
            FORECAST_STEP,
            Out::Renamed("ds", 2),
            Out::Computed(INTERVAL, &[3]),
            MODEL_NAME,
        ],
    },
    TableFunction {
        name: "ts_forecast_panel_by",
        tables: &[0],
        output: &[
            Out::Arg(1),
            FORECAST_STEP,
            Out::Arg(2),
            Out::Computed(&["yhat"], &[3]),
            MODEL_NAME,
        ],
    },
    TableFunction {
        // (source, group_col, date_col, target_col, xreg_cols, future_source, ...)
        name: "ts_forecast_exog_by",
        tables: &[0, 5],
        output: &[
            Out::Renamed("id", 1),
            FORECAST_STEP,
            Out::Renamed("date", 2),
            Out::Computed(INTERVAL, &[3, 4]),
            MODEL_NAME,
        ],
    },
    TableFunction {
        name: "ts_cv_split_by",
        tables: &[0],
        output: &[
            Out::Arg(1),
            Out::Arg(2),
            Out::Arg(3),
            Out::Computed(&["fold_id", "split"], &[]),
        ],
    },
    TableFunction {
        name: "ts_cv_folds_by",
        tables: &[0],
        output: &[
            Out::Arg(1),
            Out::Arg(2),
            Out::Arg(3),
            Out::Computed(&["fold_id", "split"], &[]),
        ],
    },
    TableFunction {
        name: "ts_fill_gaps_by",
        tables: &[0],
        output: &[Out::Arg(1), Out::Arg(2), Out::Arg(3)],
    },
    TableFunction {
        name: "ts_fill_forward_by",
        tables: &[0],
        output: &[Out::Arg(1), Out::Arg(2), Out::Arg(3)],
    },
    fill_nulls("ts_fill_nulls_forward_by"),
    fill_nulls("ts_fill_nulls_backward_by"),
    fill_nulls("ts_fill_nulls_mean_by"),
    fill_nulls("ts_fill_nulls_const_by"),
    keeps_input("ts_drop_short_by"),
    keeps_input("ts_drop_constant_by"),
    keeps_input("ts_drop_zeros_by"),
    keeps_input("ts_drop_leading_zeros_by"),
    keeps_input("ts_drop_trailing_zeros_by"),
    keeps_input("ts_drop_edge_zeros_by"),
    keeps_input("ts_drop_gappy_by"),
    TableFunction {
        name: "ts_diff_by",
        tables: &[0],
        output: &[
            Out::Arg(1),
            Out::Arg(2),
            Out::Computed(&["diff_value"], &[3]),
        ],
    },
    TableFunction {
        name: "ts_detrend_by",
        tables: &[0],
        output: &[
            Out::Arg(1),
            Out::Computed(
                &[
                    "trend",
                    "detrended",
                    "method",
                    "coefficients",
                    "rss",
                    "n_params",
                ],
                &[3],
            ),
        ],
    },
    TableFunction {
        name: "ts_stats_by",
        tables: &[0],
        output: &[Out::Arg(1), Out::Computed(TS_STATS, &[3])],
    },
    TableFunction {
        name: "ts_detect_changepoints_by",
        tables: &[0],
        output: &[
            Out::Arg(1),
            Out::Arg(2),
            Out::Computed(&["is_changepoint", "changepoint_probability"], &[3]),
        ],
    },
    TableFunction {
        name: "ts_detect_peaks_by",
        tables: &[0],
        output: &[
            Out::Arg(1),
            Out::Computed(
                &["peaks", "n_peaks", "inter_peak_distances", "mean_period"],
                &[3],
            ),
        ],
    },
    TableFunction {
        name: "ts_detect_periods_by",
        tables: &[0],
        output: &[
            Out::Arg(1),
            Out::Computed(&["periods", "n_periods", "primary_period", "method"], &[3]),
        ],
    },
    TableFunction {
        name: "ts_classify_seasonality_by",
        tables: &[0],
        output: &[
            Out::Arg(1),
            Out::Computed(
                &[
                    "timing_classification",
                    "modulation_type",
                    "has_stable_timing",
                    "timing_variability",
                    "seasonal_strength",
                    "is_seasonal",
                    "cycle_strengths",
                    "weak_seasons",
                ],
                &[3],
            ),
        ],
    },
    TableFunction {
        name: "ts_mstl_decomposition_by",
        tables: &[0],
        output: &[
            Out::Arg(1),
            Out::Computed(&["trend", "seasonal", "remainder", "periods"], &[3]),
        ],
    },
    TableFunction {
        name: "ts_data_quality_by",
        tables: &[0],
        output: &[
            Out::Renamed("unique_id", 1),
            Out::Computed(
                &[
                    "structural_score",
                    "temporal_score",
                    "magnitude_score",
                    "behavioral_score",
                    "overall_score",
                    "n_gaps",
                    "n_missing",
                    "is_constant",
                ],
                &[2, 3],
            ),
        ],
    },
    TableFunction {
        name: "ts_stationarity_by",
        tables: &[0],
        output: &[Out::Arg(1), Out::Computed(&["stationarity"], &[3])],
    },
    // anofox_statistics
    fit_predict("ols_fit_predict_by", true),
    fit_predict("ridge_fit_predict_by", true),
    fit_predict("elasticnet_fit_predict_by", true),
    fit_predict("huber_fit_predict_by", true),
    fit_predict("ransac_fit_predict_by", true),
    fit_predict("theil_sen_fit_predict_by", true),
    fit_predict("rls_fit_predict_by", true),
    fit_predict("poisson_fit_predict_by", true),
    fit_predict("alm_fit_predict_by", true),
    fit_predict("bls_fit_predict_by", true),
    fit_predict("quantile_fit_predict_by", false),
    fit_predict("pls_fit_predict_by", false),
    fit_predict("isotonic_fit_predict_by", false),
    TableFunction {
        // (source, group_col, y_col, x_cols, weight_col, options)
        name: "wls_fit_predict_by",
        tables: &[0],
        output: &[Out::Input, Out::Computed(INTERVAL, &[2, 3, 4]), IS_TRAINING],
    },
    TableFunction {
        name: "aid_by",
        tables: &[0],
        output: &[Out::Arg(1), Out::Computed(AID, &[2])],
    },
    TableFunction {
        name: "aid_anomaly_by",
        tables: &[0],
        output: &[
            Out::Arg(1),
            Out::Arg(2),
            Out::Computed(
                &[
                    "stockout",
                    "new_product",
                    "obsolete_product",
                    "high_outlier",
                    "low_outlier",
                ],
                &[3],
            ),
        ],
    },
    // anofox_tabular: one-row checks of a table (and a column).
    TableFunction {
        name: "null_rate",
        tables: &[0],
        output: &[Out::Computed(
            &[
                "status",
                "null_count",
                "total_count",
                "null_rate",
                "threshold",
                "message",
            ],
            &[1],
        )],
    },
    TableFunction {
        name: "distinct_count",
        tables: &[0],
        output: &[Out::Computed(
            &[
                "status",
                "distinct_count",
                "min_threshold",
                "max_threshold",
                "message",
            ],
            &[1],
        )],
    },
    TableFunction {
        name: "zscore",
        tables: &[0],
        output: &[Out::Computed(
            &[
                "status",
                "mean",
                "stddev",
                "outlier_count",
                "total_count",
                "outlier_rate",
                "threshold",
                "message",
            ],
            &[1],
        )],
    },
    TableFunction {
        name: "iqr",
        tables: &[0],
        output: &[Out::Computed(
            &[
                "status",
                "q1",
                "q3",
                "iqr",
                "lower_bound",
                "upper_bound",
                "outlier_count",
                "total_count",
                "multiplier",
                "message",
            ],
            &[1],
        )],
    },
    TableFunction {
        name: "isolation_forest",
        tables: &[0],
        output: &[Out::Computed(
            &[
                "status",
                "outlier_count",
                "total_count",
                "avg_value",
                "contamination",
                "n_trees",
                "message",
            ],
            &[1],
        )],
    },
    TableFunction {
        name: "volume",
        tables: &[0],
        output: &[Out::Computed(
            &[
                "status",
                "row_count",
                "min_threshold",
                "max_threshold",
                "message",
            ],
            &[],
        )],
    },
    TableFunction {
        name: "schema_check",
        tables: &[0],
        output: &[Out::Computed(
            &["status", "missing_columns", "message"],
            &[],
        )],
    },
    TableFunction {
        // (source_table, target_table, primary_key, ...)
        name: "diff_joindiff",
        tables: &[0, 1],
        output: &[Out::Computed(&["diff_type"], &[]), Out::Input],
    },
];

/// Prefixes the extensions also register their functions under.
/// Registry functions the community builds don't have (yet): measured against
/// other builds, so CI can't check them. Every other entry has a model in
/// tests/fixtures/duckdb_extensions_project that CI builds.
pub const NOT_IN_COMMUNITY_BUILDS: &[&str] = &[
    "ts_forecast_ensemble_by",
    "ts_forecast_panel_by",
    "ts_stationarity_by",
    "theil_sen_fit_predict_by",
];

const ALIAS_PREFIXES: &[&str] = &["anofox_fcst_", "anofox_tab_"];

/// The table function `name` calls (schema-qualified or not, any case).
pub fn lookup(name: &ObjectName) -> Option<&'static TableFunction> {
    let last = name.0.last()?.value.to_lowercase();
    let bare = ALIAS_PREFIXES
        .iter()
        .find_map(|p| last.strip_prefix(p))
        .unwrap_or(&last);
    REGISTRY.iter().find(|f| f.name == bare)
}

/// Table functions that read no relation of the project (files, generated
/// rows): calling them leaves column lineage complete.
fn reads_no_relation(name: &str) -> bool {
    name.starts_with("read_")
        || matches!(
            name,
            "range"
                | "generate_series"
                | "unnest"
                | "glob"
                | "parquet_scan"
                | "parquet_metadata"
                | "parquet_schema"
                | "json_each"
                | "json_tree"
                | "repeat"
                | "repeat_row"
                | "sniff_csv"
        )
}

/// Positional argument `i` of a call.
pub fn positional(args: &[FunctionArg], i: usize) -> Option<&Expr> {
    match args.get(i)? {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => Some(e),
        _ => None,
    }
}

/// Column names an argument gives: `qty`, `'qty'`, `[x1, x2]`, `['x1']`.
pub fn column_names(expr: &Expr) -> Vec<String> {
    match expr {
        Expr::Identifier(i) => vec![i.value.to_lowercase()],
        Expr::CompoundIdentifier(parts) => parts
            .last()
            .map(|i| vec![i.value.to_lowercase()])
            .unwrap_or_default(),
        Expr::Value(Value::SingleQuotedString(s)) => vec![s.to_lowercase()],
        Expr::Array(a) => a.elem.iter().flat_map(column_names).collect(),
        Expr::Nested(e) => column_names(e),
        _ => Vec::new(),
    }
}

/// The relation name an argument gives: `'orders'`, `'"db"."main"."orders"'`,
/// `orders`, `main.orders`.
pub fn relation_name(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Value(Value::SingleQuotedString(s) | Value::DoubleQuotedString(s)) => Some(s.clone()),
        Expr::Identifier(i) => Some(i.value.clone()),
        Expr::CompoundIdentifier(parts) => Some(
            parts
                .iter()
                .map(|p| p.value.as_str())
                .collect::<Vec<_>>()
                .join("."),
        ),
        _ => None,
    }
}

/// `"db"."main"."orders"` → `["db", "main", "orders"]`, lowercased.
pub fn name_parts(name: &str) -> Vec<String> {
    name.split('.')
        .map(|p| {
            p.trim()
                .trim_matches(|c| matches!(c, '"' | '`' | '[' | ']'))
                .to_lowercase()
        })
        .filter(|p| !p.is_empty())
        .collect()
}

/// A relation a model names without `ref()` / `source()`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mention {
    /// The name as written, split into lowercased parts.
    pub parts: Vec<String>,
    /// The table function whose argument names it; `None` for `from <name>`.
    pub function: Option<String>,
}

/// What [`scan`] finds in a model's SQL.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Scan {
    pub mentions: Vec<Mention>,
    /// Table functions called that [`lookup`] doesn't know and that may read
    /// a relation: column lineage stops at them.
    pub unknown_functions: Vec<String>,
}

const REL_PLACEHOLDER: &str = "__dbtl_rel_";
/// What [`super::ast_column_lineage::plain_query`] turns other Jinja into.
const JINJA_FN: &str = "__jinja__";

#[derive(Default)]
struct Scanner {
    ctes: HashSet<String>,
    scan: Scan,
}

impl Scanner {
    fn mention(&mut self, name: &str, function: Option<&str>) {
        let parts = name_parts(name);
        let Some(last) = parts.last() else { return };
        if last.starts_with(REL_PLACEHOLDER) || (parts.len() == 1 && self.ctes.contains(last)) {
            return;
        }
        let m = Mention {
            parts,
            function: function.map(str::to_string),
        };
        if !self.scan.mentions.contains(&m) {
            self.scan.mentions.push(m);
        }
    }

    fn call(&mut self, name: &ObjectName, args: &[FunctionArg]) {
        let fname = name
            .0
            .last()
            .map(|i| i.value.to_lowercase())
            .unwrap_or_default();
        let known = lookup(name);
        // A string anywhere in the call may name a relation.
        for arg in args {
            let expr = match arg {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(e))
                | FunctionArg::Named {
                    arg: FunctionArgExpr::Expr(e),
                    ..
                } => e,
                _ => continue,
            };
            if let Expr::Value(Value::SingleQuotedString(s)) = expr {
                self.mention(s, Some(&fname));
            }
        }
        match known {
            // The known functions also take the table as an identifier.
            Some(f) => {
                for &i in f.tables {
                    if let Some(expr @ (Expr::Identifier(_) | Expr::CompoundIdentifier(_))) =
                        positional(args, i)
                    {
                        if let Some(name) = relation_name(expr) {
                            self.mention(&name, Some(&fname));
                        }
                    }
                }
            }
            // `from {{ ref(var('x')) }}`: Jinja, which `gaps` reports itself.
            None if fname == JINJA_FN => {}
            None if !reads_no_relation(&fname) && !self.scan.unknown_functions.contains(&fname) => {
                self.scan.unknown_functions.push(fname);
            }
            None => {}
        }
    }
}

impl Visitor for Scanner {
    type Break = ();

    fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<()> {
        match factor {
            TableFactor::Table {
                name, args: None, ..
            } => {
                let full: Vec<&str> = name.0.iter().map(|i| i.value.as_str()).collect();
                self.mention(&full.join("."), None);
            }
            TableFactor::Table {
                name,
                args: Some(args),
                ..
            } => self.call(name, &args.args),
            TableFactor::Function { name, args, .. } => self.call(name, args),
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

/// Relations a model's SQL names without `ref()` / `source()`, and the
/// unknown table functions it calls. `None` when the SQL doesn't parse.
pub fn scan(sql: &str) -> Option<Scan> {
    let query = super::ast_column_lineage::plain_query(sql)?;
    let mut scanner = Scanner::default();
    // CTE names first: a CTE may be used before the WITH that defines it is
    // visited (nested queries).
    let _ = query.visit(&mut CteCollector(&mut scanner.ctes));
    let _ = query.visit(&mut scanner);
    Some(scanner.scan)
}

struct CteCollector<'a>(&'a mut HashSet<String>);

impl Visitor for CteCollector<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, q: &Query) -> ControlFlow<()> {
        if let Some(with) = &q.with {
            for cte in &with.cte_tables {
                self.0.insert(cte.alias.name.value.to_lowercase());
            }
        }
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Mentions as `name` or `name@function`. Every string argument is one
    /// (`'1w'` too): lint keeps those naming a relation.
    fn mentions(sql: &str) -> Vec<String> {
        scan(sql)
            .expect("parses")
            .mentions
            .into_iter()
            .map(|m| match m.function {
                Some(f) => format!("{}@{f}", m.parts.join(".")),
                None => m.parts.join("."),
            })
            .collect()
    }

    #[test]
    fn string_and_identifier_table_arguments_are_mentions() {
        let found = mentions(
            "-- depends_on: {{ ref('weekly_sales') }}\n\
             select * from ts_forecast_by('weekly_sales', material, week, qty, 'AutoETS', 13, '1w', MAP{'confidence_level': '0.9'})",
        );
        assert!(found.contains(&"weekly_sales@ts_forecast_by".to_string()));
        let found = mentions("select * from ts_stats_by(stg_sales, material, week, qty, '1w')");
        assert!(found.contains(&"stg_sales@ts_stats_by".to_string()));
        // Column arguments are not relations.
        assert!(!found.iter().any(|m| m.starts_with("material")));
    }

    #[test]
    fn refs_ctes_and_comments_are_not_mentions() {
        assert_eq!(
            mentions(
                "with base as (select * from {{ ref('orders') }})\n\
                 -- reads raw_orders\n\
                 select * from base join ts_fill_gaps_by('{{ ref(\"stg\") }}', a, b, c, '1w') f using (a)"
            ),
            vec!["1w@ts_fill_gaps_by"]
        );
    }

    #[test]
    fn hard_coded_tables_are_mentions() {
        assert_eq!(
            mentions(
                "select * from main.stg_sales s join {{ source('raw', 'items') }} i using (id)"
            ),
            vec!["main.stg_sales"]
        );
    }

    #[test]
    fn unknown_table_functions_are_listed() {
        let s = scan(
            "select * from cold_start_analogs('CP-45', 5, min_history_months := 6) \
             join range(3) r on true join read_parquet('x.parquet') p on true \
             join anofox_fcst_ts_forecast_by('t', a, b, c, 'Naive', 1, '1d', MAP{}) f on true",
        )
        .unwrap();
        assert_eq!(s.unknown_functions, vec!["cold_start_analogs"]);
    }

    #[test]
    fn lookup_takes_aliases_and_schemas() {
        let name = |s: &str| ObjectName(s.split('.').map(sqlparser::ast::Ident::new).collect());
        assert_eq!(
            lookup(&name("TS_FORECAST_BY")).unwrap().name,
            "ts_forecast_by"
        );
        assert_eq!(
            lookup(&name("main.anofox_fcst_ts_stats_by")).unwrap().name,
            "ts_stats_by"
        );
        assert_eq!(
            lookup(&name("anofox_tab_null_rate")).unwrap().name,
            "null_rate"
        );
        assert!(lookup(&name("cold_start_analogs")).is_none());
    }

    #[test]
    fn registry_names_are_unique() {
        let mut names: Vec<_> = REGISTRY.iter().map(|f| f.name).collect();
        names.sort();
        let n = names.len();
        names.dedup();
        assert_eq!(names.len(), n);
    }
}
