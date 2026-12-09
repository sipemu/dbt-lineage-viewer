//! Table functions that read a relation named in their arguments, as DuckDB
//! extensions do: `select * from ts_forecast_by('weekly_sales', material,
//! week, qty, 'AutoETS', 13, '1w', MAP{})`. dbt only sees such a dependency
//! through `ref()` (in the string, or a `-- depends_on:` comment), so these
//! calls hide lineage twice: the model may build before its input, and
//! column lineage stops at the call.
//!
//! [`TableFunctions`] holds the functions a project uses, with the columns
//! they return: from the packs in src/packs/ that apply to it and its own
//! definitions ([`super::packs`]). [`scan`] lists the relations a model names
//! without `ref()` / `source()`, and the table functions it calls that the
//! set doesn't know.

use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;

use sqlparser::ast::{
    Expr, FunctionArg, FunctionArgExpr, ObjectName, Query, TableFactor, Value, Visit, Visitor,
};

/// An argument of a call: by position (from 0) or by name (`group_col :=`).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(untagged)]
pub enum ArgRef {
    Pos(usize),
    Named(String),
}

/// Where an output column's values come from.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Src {
    /// The column(s) an argument names.
    Arg(ArgRef),
    /// A fixed column of the table an argument names (or its default):
    /// `bom_header.parent_material_id`.
    Column(ArgRef, String),
}

/// How output columns come from a table function's arguments.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Out {
    /// The columns an argument names, under their own names (group keys);
    /// none when the argument is left out.
    Arg(ArgRef),
    /// A column with a fixed name holding one input column (`ds` for the
    /// date column of `ts_forecast_by`).
    Renamed(String, Src),
    /// Columns computed from input columns.
    Computed(Vec<String>, Vec<Src>),
    /// Every column of the input relation, unchanged.
    Input,
}

/// A table function (one form of it) and the shape of its output.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct TableFunction {
    pub name: String,
    /// Arguments naming the relations it reads. Column arguments and
    /// [`Out::Input`] refer to the first.
    pub tables: Vec<ArgRef>,
    /// The table a named table argument reads when it's left out.
    pub defaults: Vec<(String, String)>,
    /// This form applies to calls with these named arguments (batch forms).
    pub when: Vec<String>,
    /// The columns it returns; `None`: unknown, column lineage stops here.
    pub output: Option<Vec<Out>>,
    /// Tables it reads without being told, by name.
    pub reads: Vec<String>,
}

impl TableFunction {
    /// The table argument `table` names in a call: its expression, or (left
    /// out) its default table.
    pub fn table_arg<'a>(&'a self, args: &'a [FunctionArg], table: &ArgRef) -> TableArg<'a> {
        match arg_expr(args, table) {
            Some(e) => TableArg::Given(e),
            None => match table {
                ArgRef::Named(n) => self
                    .defaults
                    .iter()
                    .find(|(p, _)| p == n)
                    .map(|(_, d)| TableArg::Default(d))
                    .unwrap_or(TableArg::Absent),
                ArgRef::Pos(_) => TableArg::Absent,
            },
        }
    }
}

/// See [`TableFunction::table_arg`].
pub enum TableArg<'a> {
    Given(&'a Expr),
    Default(&'a str),
    Absent,
}

/// The expression an argument reference picks from a call.
pub fn arg_expr<'a>(args: &'a [FunctionArg], r: &ArgRef) -> Option<&'a Expr> {
    match r {
        ArgRef::Pos(i) => positional(args, *i),
        ArgRef::Named(n) => args.iter().find_map(|a| match a {
            FunctionArg::Named {
                name,
                arg: FunctionArgExpr::Expr(e),
                ..
            } if name.value.eq_ignore_ascii_case(n) => Some(e),
            _ => None,
        }),
    }
}

/// Named arguments of a call, lowercased.
fn named_args(args: &[FunctionArg]) -> Vec<String> {
    args.iter()
        .filter_map(|a| match a {
            FunctionArg::Named { name, .. } => Some(name.value.to_lowercase()),
            _ => None,
        })
        .collect()
}

/// The table functions a project uses.
#[derive(Debug, Default, Clone)]
pub struct TableFunctions {
    /// Forms per name; forms with `when` first.
    by_name: HashMap<String, Vec<TableFunction>>,
    /// Name prefixes functions are also registered under, and what they
    /// stand for (`anofox_fcst_` → ``, `anofox_optimize_` → `opt_`).
    aliases: Vec<(String, String)>,
    /// Names of the packs added.
    packs: Vec<String>,
}

impl TableFunctions {
    pub fn add_pack(&mut self, pack: &super::packs::Pack) {
        self.packs.push(pack.name.clone());
        for f in &pack.functions {
            self.extend(f.to_functions().expect("pack was validated"));
        }
        for (from, to) in &pack.aliases {
            let a = (from.to_lowercase(), to.to_lowercase());
            if !self.aliases.contains(&a) {
                self.aliases.push(a);
            }
        }
    }

    /// Add functions; a form replaces an earlier one with the same name and
    /// `when`.
    pub fn extend(&mut self, functions: impl IntoIterator<Item = TableFunction>) {
        for f in functions {
            let forms = self.by_name.entry(f.name.clone()).or_default();
            forms.retain(|g| g.when != f.when);
            forms.push(f);
            forms.sort_by_key(|g| std::cmp::Reverse(g.when.len()));
        }
    }

    /// Names of the packs in the set.
    pub fn packs(&self) -> &[String] {
        &self.packs
    }

    pub fn is_empty(&self) -> bool {
        self.by_name.is_empty()
    }

    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.by_name.keys().map(String::as_str)
    }

    /// The forms of the function called `name` (any case, or under an
    /// alias).
    pub fn get(&self, name: &str) -> Option<&[TableFunction]> {
        let name = name.to_lowercase();
        self.by_name
            .get(&name)
            .or_else(|| {
                self.aliases.iter().find_map(|(from, to)| {
                    self.by_name
                        .get(&format!("{to}{}", name.strip_prefix(from.as_str())?))
                })
            })
            .map(Vec::as_slice)
    }

    /// The form of a table function a call uses (schema-qualified or not).
    pub fn lookup(&self, name: &ObjectName, args: &[FunctionArg]) -> Option<&TableFunction> {
        let forms = self.get(&name.0.last()?.value)?;
        let named = named_args(args);
        forms
            .iter()
            .find(|f| f.when.iter().all(|w| named.contains(w)))
    }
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
    /// Not in the SQL: a table the function reads by convention (`reads`).
    pub implicit: bool,
}

/// What [`scan`] finds in a model's SQL.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Scan {
    pub mentions: Vec<Mention>,
    /// Table functions called that the [`TableFunctions`] don't know (or
    /// whose output they don't), and that may read a relation: column lineage
    /// stops at them.
    pub unknown_functions: Vec<String>,
    /// Known table functions whose input table is computed at run time
    /// (`ts_forecast_by(getvariable('t'), ...)`), as `fn(arg)`.
    pub computed_inputs: Vec<String>,
}

const REL_PLACEHOLDER: &str = "__dbtl_rel_";
/// What [`super::ast_column_lineage::plain_query`] turns other Jinja into.
const JINJA_FN: &str = "__jinja__";

struct Scanner<'a> {
    functions: &'a TableFunctions,
    ctes: HashSet<String>,
    scan: Scan,
}

impl Scanner<'_> {
    fn mention(&mut self, name: &str, function: Option<&str>) {
        self.add_mention(name, function, false);
    }

    fn add_mention(&mut self, name: &str, function: Option<&str>, implicit: bool) {
        let parts = name_parts(name);
        let Some(last) = parts.last() else { return };
        if last.starts_with(REL_PLACEHOLDER) || (parts.len() == 1 && self.ctes.contains(last)) {
            return;
        }
        let m = Mention {
            parts,
            function: function.map(str::to_string),
            implicit,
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
        let known = self.functions.lookup(name, args);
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
            Some(f) => {
                let mut implicit: Vec<String> = f.reads.clone();
                let mut mentions = Vec::new();
                let mut computed = Vec::new();
                for t in &f.tables {
                    match f.table_arg(args, t) {
                        // The known functions also take the table as an identifier.
                        TableArg::Given(
                            expr @ (Expr::Identifier(_) | Expr::CompoundIdentifier(_)),
                        ) => mentions.extend(relation_name(expr)),
                        TableArg::Given(Expr::Value(_)) | TableArg::Absent => {}
                        // `getvariable('t')`, `'stg_' || x`: named at run time.
                        TableArg::Given(expr) => computed.push(format!("{fname}({expr})")),
                        // Left out: the function reads its default table.
                        TableArg::Default(d) => implicit.push(d.to_string()),
                    }
                }
                let no_output = f.output.is_none();
                for m in mentions {
                    self.mention(&m, Some(&fname));
                }
                for call in computed {
                    if !self.scan.computed_inputs.contains(&call) {
                        self.scan.computed_inputs.push(call);
                    }
                }
                for r in implicit {
                    self.add_mention(&r, Some(&fname), true);
                }
                if no_output && !self.scan.unknown_functions.contains(&fname) {
                    self.scan.unknown_functions.push(fname);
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

impl Visitor for Scanner<'_> {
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
/// table functions it calls that `functions` doesn't know. `None` when the
/// SQL doesn't parse.
pub fn scan(sql: &str, functions: &TableFunctions) -> Option<Scan> {
    let query = super::ast_column_lineage::plain_query(sql)?;
    let mut scanner = Scanner {
        functions,
        ctes: HashSet::new(),
        scan: Scan::default(),
    };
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

    fn all() -> TableFunctions {
        crate::parser::packs::all_builtin()
    }

    /// Mentions as `name` or `name@function`. Every string argument is one
    /// (`'1w'` too): lint keeps those naming a relation.
    fn mentions(sql: &str) -> Vec<String> {
        scan(sql, &all())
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
        let sql = "select * from classify_to_catalogue('items', 'catalogue') \
             join range(3) r on true join read_parquet('x.parquet') p on true \
             join anofox_fcst_ts_forecast_by('t', a, b, c, 'Naive', 1, '1d', MAP{}) f on true";
        assert_eq!(
            scan(sql, &all()).unwrap().unknown_functions,
            vec!["classify_to_catalogue"]
        );
        // Without the pack, its functions are unknown too.
        assert_eq!(
            scan(sql, &TableFunctions::default())
                .unwrap()
                .unknown_functions,
            vec!["classify_to_catalogue", "anofox_fcst_ts_forecast_by"]
        );
    }

    #[test]
    fn declared_reads_and_computed_inputs() {
        let mut f = all();
        f.extend([TableFunction {
            name: "cold_start_analogs".into(),
            tables: vec![],
            defaults: vec![],
            when: vec![],
            output: None,
            reads: vec!["bom_items".into()],
        }]);
        let s = scan(
            "select * from cold_start_analogs('CP-45', 5) \
             join ts_forecast_by(getvariable('t'), m, w, q, 'Naive', 4, '1w', MAP{}) f on true \
             join query_table('stg_' || 'sales') q on true",
            &f,
        )
        .unwrap();
        let implicit: Vec<_> = s.mentions.iter().filter(|m| m.implicit).collect();
        assert_eq!(implicit.len(), 1);
        assert_eq!(implicit[0].parts, ["bom_items"]);
        assert_eq!(implicit[0].function.as_deref(), Some("cold_start_analogs"));
        // Known, but its output isn't: column lineage stops there.
        assert_eq!(s.unknown_functions, ["cold_start_analogs"]);
        assert_eq!(
            s.computed_inputs,
            [
                "ts_forecast_by(getvariable('t'))",
                "query_table('stg_' || 'sales')"
            ]
        );
    }

    #[test]
    fn lookup_takes_aliases_and_schemas() {
        let f = all();
        let name = |s: &str| ObjectName(s.split('.').map(sqlparser::ast::Ident::new).collect());
        let found = |s: &str| f.lookup(&name(s), &[]).map(|t| t.name.clone());
        assert_eq!(found("TS_FORECAST_BY").as_deref(), Some("ts_forecast_by"));
        assert_eq!(
            found("main.anofox_fcst_ts_stats_by").as_deref(),
            Some("ts_stats_by")
        );
        assert_eq!(found("anofox_tab_null_rate").as_deref(), Some("null_rate"));
        assert_eq!(
            found("anofox_optimize_pack_by").as_deref(),
            Some("opt_pack_by")
        );
        assert_eq!(found("classify_to_catalogue"), None);
    }
}
