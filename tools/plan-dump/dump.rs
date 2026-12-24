#![allow(dead_code)]
//! Writes the plans that rules get and the rules' results, as text: from the unit tests or while SQL runs.
use crate::{OptimizerConfig, OptimizerRule};
use arrow::datatypes::DataType;
use datafusion_common::tree_node::Transformed;
use datafusion_common::*;
use datafusion_expr::expr::*;
use datafusion_expr::logical_plan::MaterializedCtePlan;
use datafusion_expr::*;
use std::fmt::Write as _;
use std::io::Write as _;

pub fn word(s: &str) -> String {
    let ok = !s.is_empty() && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.') && !s.as_bytes()[0].is_ascii_digit();
    if ok { s.to_string() } else { quoted(s) }
}
fn quoted(s: &str) -> String { format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n")) }
fn ty(t: &DataType) -> String {
    match t {
        DataType::Int8 => "i8".into(), DataType::Int16 => "i16".into(), DataType::Int32 => "i32".into(), DataType::Int64 => "i64".into(),
        DataType::UInt8 => "u8".into(), DataType::UInt16 => "u16".into(), DataType::UInt32 => "u32".into(), DataType::UInt64 => "u64".into(),
        DataType::Float32 => "f32".into(), DataType::Float64 => "f64".into(), DataType::Boolean => "bool".into(), DataType::Utf8 => "str".into(),
        t => quoted(&t.to_string()),
    }
}
fn field(f: &arrow::datatypes::Field) -> String { format!("{}:{}{}", if f.name().contains('.') { quoted(f.name()) } else { word(f.name()) }, ty(f.data_type()), if f.is_nullable() { "?" } else { "" }) }
fn list(es: &[Expr]) -> String { format!("[{}]", es.iter().map(expr).collect::<Vec<_>>().join(" ")) }
fn column(c: &Column) -> String {
    match &c.relation {
        None if word(&c.name) == c.name && !c.name.contains('.') => c.name.clone(),
        Some(r) if table(r) == r.to_string() && word(&c.name) == c.name && !c.name.contains('.') => format!("{r}.{}", c.name),
        None => format!("(col - {})", word(&c.name)),
        Some(r) => format!("(col {} {})", table(r), word(&c.name)),
    }
}
fn sort(s: &SortExpr) -> String {
    format!("({} {}{})", if s.asc { "asc" } else { "desc" }, expr(&s.expr), if s.nulls_first == s.asc { if s.nulls_first { " first" } else { " last" } } else { "" })
}
fn sorts(s: &[SortExpr]) -> String { format!("[{}]", s.iter().map(sort).collect::<Vec<_>>().join(" ")) }
fn items(name: &str, t: &DataType, a: &arrow::array::ArrayRef) -> String {
    format!("({name} {} [{}])", ty(t), (0..a.len()).map(|i| lit(&ScalarValue::try_from_array(a, i).unwrap())).collect::<Vec<_>>().join(" "))
}
/// A table's name; its parts are split by bars when one has a dot inside.
fn table(r: &TableReference) -> String {
    let parts: Vec<&str> = r.catalog().into_iter().chain(r.schema()).chain([r.table()]).collect();
    if parts.iter().any(|p| p.contains('.')) { quoted(&format!("|{}", parts.join("|"))) } else { word(&parts.join(".")) }
}
fn number(t: &DataType, n: impl std::fmt::Display) -> String { format!("(lit {} {n})", ty(t)) }
fn lit(v: &ScalarValue) -> String {
    let t = v.data_type();
    if v.is_null() { return format!("null:{}", ty(&t)); }
    match v {
        ScalarValue::Boolean(Some(b)) => b.to_string(),
        ScalarValue::Utf8(Some(s)) => quoted(s),
        ScalarValue::Int64(Some(n)) => n.to_string(),
        _ if t.is_integer() || t.is_floating() => format!("{v}:{}", ty(&t)),
        ScalarValue::Utf8View(Some(s)) | ScalarValue::LargeUtf8(Some(s)) => format!("(lit {} {})", ty(&t), quoted(s)),
        ScalarValue::Binary(Some(b)) | ScalarValue::BinaryView(Some(b)) | ScalarValue::LargeBinary(Some(b)) | ScalarValue::FixedSizeBinary(_, Some(b)) =>
            format!("(lit {} {})", ty(&t), quoted(&b.iter().map(|x| format!("{x:02x}")).collect::<String>())),
        ScalarValue::Decimal32(Some(n), ..) | ScalarValue::Date32(Some(n)) | ScalarValue::Time32Second(Some(n)) | ScalarValue::Time32Millisecond(Some(n)) | ScalarValue::IntervalYearMonth(Some(n)) => number(&t, n),
        ScalarValue::Decimal64(Some(n), ..) | ScalarValue::Date64(Some(n)) | ScalarValue::Time64Microsecond(Some(n)) | ScalarValue::Time64Nanosecond(Some(n)) => number(&t, n),
        ScalarValue::TimestampSecond(Some(n), _) | ScalarValue::TimestampMillisecond(Some(n), _) | ScalarValue::TimestampMicrosecond(Some(n), _) | ScalarValue::TimestampNanosecond(Some(n), _) => number(&t, n),
        ScalarValue::DurationSecond(Some(n)) | ScalarValue::DurationMillisecond(Some(n)) | ScalarValue::DurationMicrosecond(Some(n)) | ScalarValue::DurationNanosecond(Some(n)) => number(&t, n),
        ScalarValue::Decimal128(Some(n), ..) => number(&t, n),
        ScalarValue::IntervalMonthDayNano(Some(n)) => format!("(lit {} {} {} {})", ty(&t), n.months, n.days, n.nanoseconds),
        ScalarValue::IntervalDayTime(Some(n)) => format!("(lit {} {} {})", ty(&t), n.days, n.milliseconds),
        ScalarValue::List(a) => items("list", &t, &a.value(0)),
        ScalarValue::LargeList(a) => items("list", &t, &a.value(0)),
        ScalarValue::FixedSizeList(a) => items("list", &t, &a.value(0)),
        ScalarValue::Struct(a) => format!("(struct {} [{}])", ty(&t), a.columns().iter().map(|c| lit(&ScalarValue::try_from_array(c, 0).unwrap())).collect::<Vec<_>>().join(" ")),
        ScalarValue::Dictionary(_, v) => format!("(dict {} {})", ty(&t), lit(v)),
        _ => format!("(UNSUPPORTED {})", ty(&t)),
    }
}
fn sub(s: &Subquery) -> String {
    let mut own = String::new();
    let refs = s.subquery.all_out_ref_exprs();
    if refs != s.outer_ref_columns { own = format!(" !outer{}", list(&s.outer_ref_columns)); }
    format!("\n{}{own}", plan(&s.subquery))
}
pub fn expr(e: &Expr) -> String {
    let one = |n: &str, e: &Expr| format!("({n} {})", expr(e));
    match e {
        Expr::Alias(a) => match &a.relation {
            None => format!("(as {} {})", expr(&a.expr), word(&a.name)),
            Some(r) => format!("(as {} {} {})", expr(&a.expr), table(r), word(&a.name)),
        },
        Expr::Column(c) => column(c),
        Expr::Literal(v, _) => lit(v),
        Expr::BinaryExpr(b) => format!("({} {} {})", b.op.to_string().replace(' ', "_"), expr(&b.left), expr(&b.right)),
        Expr::Like(l) => format!("({}{} {} {}{})", if l.negated { "not" } else { "" }, if l.case_insensitive { "ilike" } else { "like" }, expr(&l.expr), expr(&l.pattern), l.escape_char.map(|c| format!(" {}", quoted(&c.to_string()))).unwrap_or_default()),
        Expr::Not(e) => one("not", e), Expr::IsNotNull(e) => one("isnotnull", e), Expr::IsNull(e) => one("isnull", e),
        Expr::IsTrue(e) => one("istrue", e), Expr::IsFalse(e) => one("isfalse", e), Expr::IsUnknown(e) => one("isunknown", e),
        Expr::IsNotTrue(e) => one("isnottrue", e), Expr::IsNotFalse(e) => one("isnotfalse", e), Expr::IsNotUnknown(e) => one("isnotunknown", e),
        Expr::Negative(e) => one("neg", e),
        Expr::Between(b) => format!("({} {} {} {})", if b.negated { "notbetween" } else { "between" }, expr(&b.expr), expr(&b.low), expr(&b.high)),
        Expr::Case(c) => {
            let o = |e: &Option<Box<Expr>>| e.as_ref().map(|e| expr(e)).unwrap_or("-".into());
            let w: Vec<String> = c.when_then_expr.iter().map(|(a, b)| format!("{} {}", expr(a), expr(b))).collect();
            format!("(case {} [{}] {})", o(&c.expr), w.join(" "), o(&c.else_expr))
        }
        Expr::Cast(c) => format!("(cast {} {})", ty(c.field.data_type()), expr(&c.expr)),
        Expr::TryCast(c) => format!("(trycast {} {})", ty(c.field.data_type()), expr(&c.expr)),
        Expr::ScalarFunction(f) => format!("(fn {} {})", word(f.func.name()), list(&f.args)),
        Expr::AggregateFunction(a) => {
            let p = &a.params;
            let mut s = format!("(agg {} {}", word(a.func.name()), list(&p.args));
            if p.distinct { s += " distinct" }
            if let Some(f) = &p.filter { write!(s, " (filter {})", expr(f)).unwrap() }
            if !p.order_by.is_empty() { write!(s, " (order {})", sorts(&p.order_by)).unwrap() }
            if let Some(n) = &p.null_treatment { write!(s, " {}", format!("{n:?}").to_lowercase()).unwrap() }
            s + ")"
        }
        Expr::WindowFunction(w) => {
            let p = &w.params;
            let mut s = format!("({} {} {} {} {}", if matches!(w.fun, WindowFunctionDefinition::AggregateUDF(_)) { "winagg" } else { "win" }, word(w.fun.name()), list(&p.args), list(&p.partition_by), sorts(&p.order_by));
            if p.window_frame != WindowFrame::new(if p.order_by.is_empty() { None } else { Some(false) }) { write!(s, " (frame {})", quoted(&p.window_frame.to_string())).unwrap() }
            if p.distinct { s += " distinct" }
            if let Some(f) = &p.filter { write!(s, " (filter {})", expr(f)).unwrap() }
            if let Some(n) = &p.null_treatment { write!(s, " {}", format!("{n:?}").to_lowercase()).unwrap() }
            s + ")"
        }
        Expr::InList(l) => format!("({} {} {})", if l.negated { "notin" } else { "in" }, expr(&l.expr), list(&l.list)),
        Expr::Exists(x) => format!("({} {})", if x.negated { "notexists" } else { "exists" }, sub(&x.subquery)),
        Expr::InSubquery(x) => format!("({} {} {})", if x.negated { "notinquery" } else { "inquery" }, expr(&x.expr), sub(&x.subquery)),
        Expr::SetComparison(x) => format!("({} {} {} {})", x.quantifier.to_string().to_lowercase(), x.op.to_string().replace(' ', "_"), expr(&x.expr), sub(&x.subquery)),
        Expr::ScalarSubquery(q) => format!("(scalar {})", sub(q)),
        Expr::GroupingSet(GroupingSet::Rollup(e)) => format!("(rollup {})", list(e)),
        Expr::GroupingSet(GroupingSet::Cube(e)) => format!("(cube {})", list(e)),
        Expr::GroupingSet(GroupingSet::GroupingSets(s)) => format!("(sets {})", s.iter().map(|e| list(e)).collect::<Vec<_>>().join(" ")),
        Expr::OuterReferenceColumn(f, c) => format!("(outer {}{} {})", ty(f.data_type()), if f.is_nullable() { "?" } else { "" }, column(c)),
        Expr::Unnest(u) => one("unnest", &u.expr),
        e => format!("(UNSUPPORTED {})", quoted(&e.to_string())),
    }
}
/// How the table takes filters, and the columns for which it applies them exactly.
fn pushdown(t: &TableScan) -> String {
    let schema = t.source.schema();
    let answer = |c: &str| {
        let e = Expr::Column(Column::new_unqualified(c)).is_not_null();
        t.source.supports_filters_pushdown(&[&e]).ok().map(|a| a[0].clone())
    };
    let answers: Vec<_> = schema.fields().iter().map(|f| answer(f.name())).collect();
    let exact: Vec<String> = schema.fields().iter().zip(&answers).filter(|(_, a)| **a == Some(TableProviderFilterPushDown::Exact)).map(|(f, _)| word(f.name())).collect();
    if exact.len() == answers.len() { return if exact.is_empty() { String::new() } else { " (pushdown exact)".into() } }
    let mut s = String::new();
    if answers.contains(&Some(TableProviderFilterPushDown::Inexact)) { s += " (pushdown inexact)" }
    if !exact.is_empty() { write!(s, " (exact {})", exact.join(" ")).unwrap() }
    s
}
fn indent(s: &str) -> String { s.lines().map(|l| format!("\n  {l}")).collect() }
fn schema(s: &DFSchema) -> String {
    s.iter().map(|(q, f)| match q { None => field(f), Some(q) => format!("{}.{}", table(q), field(f)) }).collect::<Vec<_>>().join(" ")
}
fn opt(e: &Option<Box<Expr>>) -> String { e.as_ref().map(|e| expr(e)).unwrap_or("-".into()) }
pub fn plan(p: &LogicalPlan) -> String {
    let head = match p {
        // Rules may give a projection another schema than its expressions have.
        LogicalPlan::Projection(p) => match Projection::try_new(p.expr.clone(), p.input.clone()) {
            Ok(q) if schema(&q.schema) != schema(&p.schema) => format!("projectas ({}) {}", schema(&p.schema), list(&p.expr)),
            _ => format!("project {}", list(&p.expr)),
        },
        LogicalPlan::Filter(p) => format!("filter {}", expr(&p.predicate)),
        LogicalPlan::Window(p) => format!("window {}", list(&p.window_expr)),
        LogicalPlan::Aggregate(p) => format!("aggregate {} {}", list(&p.group_expr), list(&p.aggr_expr)),
        LogicalPlan::Sort(p) => format!("sort {} {}", sorts(&p.expr), p.fetch.map(|n| n.to_string()).unwrap_or("-".into())),
        LogicalPlan::Join(j) => {
            let on: Vec<String> = j.on.iter().map(|(a, b)| format!("{} {}", expr(a), expr(b))).collect();
            let mut s = format!("join {} [{}] {}", j.join_type.to_string().to_lowercase(), on.join(" "), j.filter.as_ref().map(expr).unwrap_or("-".into()));
            if j.join_constraint == JoinConstraint::Using { s += " using" }
            if j.null_equality == NullEquality::NullEqualsNull { s += " nullsequal" }
            if j.null_aware { write!(s, " nullaware:{}", j.null_aware_value_keys).unwrap() }
            s
        }
        LogicalPlan::Union(u) => {
            // The names and types of the output, when they are not those of the first input.
            let same = u.schema.iter().zip(u.inputs[0].schema().iter()).all(|((_, a), (_, b))| a.name() == b.name() && a.data_type() == b.data_type());
            if same { "union".into() } else { format!("union ({})", schema(&u.schema)) }
        }
        LogicalPlan::TableScan(t) => {
            let f: Vec<String> = t.source.schema().fields().iter().map(|f| field(f)).collect();
            let mut s = format!("scan {} ({})", table(&t.table_name), f.join(" "));
            if let Some(p) = &t.projection { write!(s, " (columns {})", p.iter().map(|i| i.to_string()).collect::<Vec<_>>().join(" ")).unwrap() }
            if !t.filters.is_empty() { write!(s, " (filters {})", list(&t.filters)).unwrap() }
            if let Some(n) = t.fetch { write!(s, " (fetch {n})").unwrap() }
            write!(s, "{}", pushdown(t)).unwrap();
            if let Some(n) = t.skip { write!(s, " (skip {n})").unwrap() }
            for c in t.source.constraints().into_iter().flat_map(|c| c.iter()) {
                let (n, i) = match c { Constraint::PrimaryKey(i) => ("primary", i), Constraint::Unique(i) => ("unique", i) };
                write!(s, " ({n} {})", i.iter().map(|i| i.to_string()).collect::<Vec<_>>().join(" ")).unwrap()
            }
            s
        }
        LogicalPlan::EmptyRelation(e) => format!("empty {} ({})", e.produce_one_row as u8, schema(&e.schema)),
        LogicalPlan::Subquery(q) => {
            let refs = q.subquery.all_out_ref_exprs();
            if refs == q.outer_ref_columns { "subquery".into() } else { format!("subquery {}", list(&q.outer_ref_columns)) }
        }
        LogicalPlan::SubqueryAlias(a) => format!("alias {}", table(&a.alias)),
        LogicalPlan::Limit(l) => format!("limit {} {}", opt(&l.skip), opt(&l.fetch)),
        LogicalPlan::Values(v) => format!("values ({}) {}", schema(&v.schema), v.values.iter().map(|r| list(r)).collect::<Vec<_>>().join(" ")),
        LogicalPlan::Distinct(Distinct::All(_)) => "distinct".into(),
        LogicalPlan::Distinct(Distinct::On(d)) => format!("distincton {} {} {}", list(&d.on_expr), list(&d.select_expr), d.sort_expr.as_ref().map(|s| sorts(s)).unwrap_or("-".into())),
        LogicalPlan::RecursiveQuery(r) => format!("recursive {} {}", word(&r.name), r.is_distinct as u8),
        LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(c)) => format!("cte {} {}", c.id().as_u64(), word(c.name())),
        LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(c)) => format!("ctescan {} {} {} ({})", c.id().as_u64(), word(c.name()),
            c.projection().map(|p| format!("[{}]", p.iter().map(|i| i.to_string()).collect::<Vec<_>>().join(" "))).unwrap_or("-".into()), schema(c.schema())),
        LogicalPlan::Unnest(u) => format!(
            "unnest [{}]{}{}", u.exec_columns.iter().map(column).collect::<Vec<_>>().join(" "), if u.options.null_handling == NullHandling::Drop { " dropnulls" } else { "" },
            u.options.recursions.iter().map(|r| format!(" ({} {} {})", column(&r.input_column), column(&r.output_column), r.depth)).collect::<String>()
        ),
        p => format!("UNSUPPORTED {}", quoted(&p.display().to_string())),
    };
    let inputs: String = p.inputs().into_iter().map(|q| indent(&plan(q))).collect();
    format!("({head}{inputs})")
}
fn write(kind: &str, rules: &str, passes: usize, input: &str, out: Result<(bool, &LogicalPlan)>) {
    let Ok(path) = std::env::var("PLAN_DUMP") else { return };
    let (ok, text, full) = match out {
        Ok((_, p)) => ("plan", p.display_indent().to_string(), p.display_indent_schema().to_string()),
        Err(e) => ("error", e.strip_backtrace(), String::new()),
    };
    let t = std::thread::current();
    let s = format!("#### {} {kind} {rules} {passes} {ok}\n{input}\n---- plain\n{text}\n---- schema\n{full}\n", t.name().unwrap_or("-"));
    std::fs::OpenOptions::new().create(true).append(true).open(path).unwrap().write_all(s.as_bytes()).unwrap();
}
const TEST_FUNCTIONS: [&str; 12] = ["leaf_udf", "keep_in_place_udf", "column_udf", "literal_udf", "TestScalarUDF", "strict_test", "non_strict_test", "volatile_test", "scalar_fn_mock", "my_udf", "random", "get_field_like"];
const TEST_AGGREGATES: [&str; 8] = ["custom_udaf", "my_agg", "first_seen", "needs_dedup", "counts_uniques", "silent", "unsupported", "optimize"];
/// The functions that only the tests have, as `%scalar` and `%aggregate` lines.
fn functions(p: &LogicalPlan) -> String {
    use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
    let mut out: Vec<String> = vec![];
    p.apply_with_subqueries(|p| {
        p.apply_expressions(|e| {
            e.apply(|e| {
                let line = match e {
                    Expr::ScalarFunction(f) if TEST_FUNCTIONS.contains(&f.func.name()) => {
                        let place = |a: ExpressionPlacement| format!("{:?}", f.func.placement(&[a, ExpressionPlacement::Literal]));
                        let (c, k) = (place(ExpressionPlacement::Column), place(ExpressionPlacement::KeepInPlace));
                        Some(format!("%scalar {} {:?} {} {} {}\n", f.func.name(), f.func.signature().volatility, f.func.inner().return_type(&[]).map(|t| ty(&t)).unwrap_or("u32".into()),
                            if c == k { c } else { "ByBase".to_string() }, if f.func.inner().is_strict() { "strict" } else { "-" }))
                    }
                    Expr::AggregateFunction(f) if TEST_AGGREGATES.contains(&f.func.name()) =>
                        Some(format!("%aggregate {} {:?} {} {:?}\n", f.func.name(), f.func.signature().volatility, f.func.inner().return_type(&[DataType::UInt32]).map(|t| ty(&t)).unwrap_or("u32".into()), f.func.inner().distinct_handling())),
                    _ => None,
                };
                if let Some(l) = line && !out.contains(&l) { out.push(l) }
                Ok(TreeNodeRecursion::Continue)
            })
        })
    }).unwrap();
    out.concat()
}
fn settings(config: &dyn OptimizerConfig) -> String {
    let c = config.options();
    let o = &c.optimizer;
    let mut s = String::new();
    // The options that rules read, when they are not the defaults of `expr.PlanConfig`.
    for (name, value, default) in [
        ("filter_null_join_keys", o.filter_null_join_keys, false), ("enable_unions_to_filter", o.enable_unions_to_filter, false),
        ("enable_row_number_to_aggregate", o.enable_row_number_to_aggregate, false), ("single_distinct_prefer_native", o.single_distinct_prefer_native, false),
        ("enable_physical_uncorrelated_scalar_subquery", o.enable_physical_uncorrelated_scalar_subquery, true),
        ("enable_leaf_expression_pushdown", o.enable_leaf_expression_pushdown, true), ("enable_ansi_mode", c.execution.enable_ansi_mode, false),
    ] {
        if value != default { writeln!(s, "%set {name}").unwrap() }
    }
    if c.execution.target_partitions == 1 { s += "%set one_partition\n" }
    s
}
/// The text of a plan, only when it is wanted.
pub fn before(p: &LogicalPlan, config: &dyn OptimizerConfig) -> String {
    if std::env::var("PLAN_DUMP").is_err() { return String::new() }
    let o = &config.options().optimizer;
    let mut s = settings(config);
    s + &functions(p) + &plan(p)
}
pub fn optimized(rules: &str, passes: usize, input: &str, out: &Result<LogicalPlan>) {
    write("optimize", rules, passes, input, match out { Ok(p) => Ok((true, p)), Err(e) => plan_err!("{}", e.strip_backtrace()) })
}
/// `rule.rewrite` on the top node.
pub fn rewrite(rule: &dyn OptimizerRule, p: LogicalPlan, config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
    let input = before(&p, config);
    let r = rule.rewrite(p, config);
    write("rewrite", rule.name(), 1, &input, match &r { Ok(t) => Ok((t.transformed, &t.data)), Err(e) => plan_err!("{}", e.strip_backtrace()) });
    r
}

/// While SQL runs, with `RULE_DUMP` set: the plan before a rule.
pub fn before_rule(p: &LogicalPlan, config: &dyn OptimizerConfig) -> Option<String> {
    std::env::var("RULE_DUMP").ok()?;
    Some(format!("{}%ids {}\n{}", settings(config), config.alias_generator().peek() - 1, plan(p)))
}
/// The same plan after the rule. Every pair is written once.
pub fn after_rule(rule: &str, input: Option<String>, p: &LogicalPlan) {
    use std::collections::HashSet;
    use std::hash::{DefaultHasher, Hash, Hasher};
    use std::sync::{LazyLock, Mutex};
    type Out = (HashSet<u64>, std::io::BufWriter<std::fs::File>);
    static OUT: LazyLock<Mutex<Out>> = LazyLock::new(|| {
        let file = std::fs::File::create(std::env::var("RULE_DUMP").unwrap()).unwrap();
        Mutex::new((HashSet::new(), std::io::BufWriter::new(file)))
    });
    let Some(input) = input else { return };
    if let Some(i) = input.find("UNSUPPORTED") {
        eprintln!("DUMP {}", input[i..].chars().take(60).collect::<String>().replace('\n', " "));
        return;
    }
    let mut h = DefaultHasher::new();
    (rule, &input).hash(&mut h);
    let mut out = OUT.lock().unwrap();
    if !out.0.insert(h.finish()) { return }
    let n = out.0.len();
    write!(out.1, "#### {n} {rule} 1\n{input}\n----\n{}\n", p.display_indent_schema()).unwrap();
    out.1.flush().unwrap();
}
