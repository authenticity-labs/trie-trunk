//! Query syntax is lowered to one application plan. No codec or storage logic.
pub mod completion;
pub mod taxonomy;
mod join;
mod predicates;
mod grouped;
mod qualifiers;
pub use qualifiers::normalize_alias;

pub fn normalize_query(q: &mut Query) -> Result<(), String> {
    qualifiers::normalize_alias(q)?;
    predicates::normalize_comparisons(q);
    Ok(())
}
use predicates::truth;
use serde_json::{Value as Json, json};
use sqlparser::{ast::*, dialect::{AnsiDialect, Dialect}, parser::Parser};
use std::collections::HashSet;

// sqlparser disables aggregate FILTER in its ANSI dialect by default.
#[derive(Debug)]
struct SqlDialect;
impl Dialect for SqlDialect {
    fn is_identifier_start(&self, ch: char) -> bool { AnsiDialect {}.is_identifier_start(ch) }
    fn is_identifier_part(&self, ch: char) -> bool { AnsiDialect {}.is_identifier_part(ch) }
    fn identifier_quote_style(&self, ident: &str) -> Option<char> { AnsiDialect {}.identifier_quote_style(ident) }
    fn supports_nested_comments(&self) -> bool { true }
    fn require_interval_qualifier(&self) -> bool { true }
    fn supports_filter_during_aggregation(&self) -> bool { true }
}

pub use crate::relational::{Selection, Relational, reduce};
/// The same language operations serve native sockets and the WASM adapter.
/// Parsing and completion never depend on a browser or a storage transport.
pub fn request(v: &Json) -> Result<Json, String> {
    match v["op"].as_str() {
        Some("text-posting") => {
            let fields: HashSet<String> = serde_json::from_value(v["fields"].clone()).map_err(|e|e.to_string())?;
            let query = crate::Query::new().filter(crate::request::predicate(&v["predicate"]).map_err(|e|e.to_string())?);
            Ok(query.text_posting(|field| fields.contains(field)).map(|term| json!({
                "fields":term.fields, "value":term.value,
                "op":match term.operation {crate::TextMatch::Equal => "equal", crate::TextMatch::Contains => "contains"}
            })).unwrap_or(Json::Null))
        }
        Some("predicate") => {
            let fields: Vec<String> = serde_json::from_value(v["fields"].clone()).map_err(|e|e.to_string())?;
            Ok(crate::request::plan_predicate(&v["plan"], &fields).map_err(|e|e.to_string())?.unwrap_or(Json::Null))
        }
        Some("prepare") => {
            let fields: Vec<String> = serde_json::from_value(v["fields"].clone()).map_err(|e|e.to_string())?;
            parse_execution(v["text"].as_str().ok_or("Missing query")?,&fields,None,true)
        },
        Some("parse") => {
            let fields: Vec<String> = serde_json::from_value(v["fields"].clone())
                .map_err(|e| e.to_string())?;
            parse(v["text"].as_str().ok_or("Missing query")?, &fields)
        }
        Some("complete") => {
            let fields: Vec<completion::Field> = serde_json::from_value(v["fields"].clone())
                .map_err(|e| e.to_string())?;
            let caret = usize::try_from(v["caret"].as_u64().ok_or("Missing caret")?)
                .map_err(|_| "Caret exceeds platform size")?;
            completion::complete(v["text"].as_str().ok_or("Missing query")?, caret, &fields)
        }
        Some("reduce") => reduce(&v["plan"], v["rows"].as_array().ok_or("Missing rows")?),
        _ => Err("Unknown query operation".into()),
    }
}
/// Treat an adjacent @ and identifier as a field selector in field positions.
pub fn statements(dialect: &dyn sqlparser::dialect::Dialect, sql: &str) -> Result<Vec<Statement>, String> {
    let parser = Parser::new(dialect).with_recursion_limit(64);
    if !sql.contains('@') {
        return parser.try_with_sql(sql).and_then(|mut p| p.parse_statements()).map_err(|e| e.to_string());
    }
    use sqlparser::tokenizer::{Token, Tokenizer};
    let tokens = Tokenizer::new(dialect, sql).tokenize_with_location().map_err(|e| e.to_string())?;
    let mut input = tokens.into_iter().peekable();
    let mut tokens = Vec::with_capacity(input.len());
    while let Some(mut token) = input.next() {
        if token.token == Token::AtSign {
            if let Some(next) = input.next_if(|t| matches!(&t.token, Token::Word(w) if w.quote_style.is_none())) {
                let Token::Word(word) = next.token else { unreachable!() };
                token.token = Token::make_word(&format!("@{}", word.value.to_ascii_lowercase()), Some('"'));
                token.span.end = next.span.end;
            }
        }
        tokens.push(token);
    }
    parser.with_tokens_with_locations(tokens).parse_statements().map_err(|e| e.to_string())
}
fn name(e: &Expr) -> Result<String, String> {
    match e {
        Expr::Identifier(i) => Ok(if i.quote_style.is_some() {
            i.value.clone()
        } else {
            i.value.to_lowercase()
        }),
        _ => Err("Use an unqualified field name, or quote a qualified metadata name".into()),
    }
}
fn operand(e:&Expr)->Result<(String,Option<crate::cast::Spec>),String> {
    if let Expr::Cast{kind,expr,data_type,format}=e {
        if format.is_some() || !matches!(kind,CastKind::Cast|CastKind::TryCast){return Err("Unsupported CAST syntax".into());}
        use crate::cast::Target::*;
        let (target,bytes)=match data_type.to_string().as_str(){
            "TINYINT"=>(Int,1),"SMALLINT"=>(Int,2),"INT"|"INTEGER"=>(Int,4),"BIGINT"=>(Int,8),
            "REAL"=>(Float,4),"DOUBLE"|"DOUBLE PRECISION"|"FLOAT"=>(Float,8),"BOOL"|"BOOLEAN"=>(Bool,1),
            _=>return Err(format!("Unsupported CAST target {data_type}")),
        };
        Ok((name(expr)?,Some(crate::cast::Spec{target,bytes,tolerant:matches!(kind,CastKind::TryCast)})))
    }else{Ok((name(e)?,None))}
}
pub fn parse(text: &str, fields: &[String]) -> Result<Json, String> {
    parse_scoped(text, fields, None)
}

pub fn parse_scoped(
    text: &str,
    fields: &[String],
    catalog: Option<&taxonomy::Scope<'_>>,
) -> Result<Json, String> {
    parse_execution(text, fields, catalog.map(|scope| move |name: &[String]| scope.resolve(name))
        .as_ref().map(|f| f as &ResolveTable<'_>), false)
}
type ResolveTable<'a> = dyn Fn(&[String]) -> Result<taxonomy::Source, String> + 'a;

pub fn prepare_scoped(
    text: &str,
    resolve: &ResolveTable<'_>,
    fields: impl FnOnce(Option<&taxonomy::Source>) -> Result<Vec<String>, String>,
) -> Result<Json, String> {
    parse_with_fields(text, fields, Some(resolve), true)
}

fn parse_execution(text:&str,fields:&[String],catalog:Option<&ResolveTable<'_>>,execution:bool)->Result<Json,String> {
    parse_with_fields(text, |_| Ok(fields.iter().cloned().collect()), catalog, execution)
}

fn parse_with_fields(
    text: &str,
    fields: impl FnOnce(Option<&taxonomy::Source>) -> Result<Vec<String>, String>,
    catalog: Option<&ResolveTable<'_>>,
    execution: bool,
) -> Result<Json, String> {
    if text.len() > 8192 {
        return Err("Query too long".into());
    }
    let mut statements = statements(&SqlDialect, text)?;
    if statements.len() != 1 {
        return Err("Provide one SELECT statement".into());
    }
    let Statement::Query(q) = &mut statements[0] else {
        return Err("Only SELECT is supported".into());
    };
    compile(q, fields, catalog, execution)
}

/// Lower an already parsed, source-bound SELECT through the native/WASM planner.
pub fn prepare_ast(q: &mut Query, fields: &[String]) -> Result<Json, String> {
    if q.to_string().len() > 8192 {
        return Err("Query too long".into());
    }
    compile(q, |_| Ok(fields.to_vec()), None, true)
}

fn compile(q: &mut Query, fields:impl FnOnce(Option<&taxonomy::Source>)->Result<Vec<String>,String>, catalog:Option<&ResolveTable<'_>>, execution:bool)->Result<Json,String> {
    if q.with.is_some()
        || q.fetch.is_some()
        || !q.locks.is_empty()
        || q.for_clause.is_some()
        || q.settings.is_some()
        || q.format_clause.is_some()
        || !q.pipe_operators.is_empty()
    {
        return Err("Unsupported SELECT clause".into());
    }
    normalize_query(q)?;
    let SetExpr::Select(s) = q.body.as_ref() else {
        return Err("Set operations and subqueries are not supported".into());
    };
    if matches!(s.distinct, Some(Distinct::On(_)))
        || s.top.is_some()
        || s.into.is_some()
        || s.exclude.is_some()
        || s.qualify.is_some()
        || s.prewhere.is_some()
        || s.select_modifiers.is_some()
        || !s.optimizer_hints.is_empty()
        || !s.lateral_views.is_empty()
        || !s.connect_by.is_empty()
        || !s.cluster_by.is_empty()
        || !s.distribute_by.is_empty()
        || !s.sort_by.is_empty()
        || !s.named_window.is_empty()
        || s.value_table_mode.is_some()
    {
        return Err("Unsupported SELECT clause".into());
    }
    let mut plan = json!({});
    match &q.limit_clause {
        None => {}
        Some(LimitClause::LimitOffset { limit, offset, limit_by }) if execution && limit_by.is_empty() => {
            for (name, expr) in [("limit", limit.as_ref()), ("offset", offset.as_ref().map(|o| &o.value))] {
                if let Some(expr) = expr {
                    let invalid = || format!("Expected a nonnegative {}", name.to_uppercase());
                    let Expr::Value(v) = expr else { return Err(invalid()); };
                    let Value::Number(n, _) = &v.value else { return Err(invalid()); };
                    plan[name] = json!(n.parse::<usize>().map_err(|_| invalid())?);
                }
            }
        }
        _ => return Err("Unsupported SELECT pagination".into()),
    }
    if execution && s.from.len() == 1 && !s.from[0].joins.is_empty() {
        let mut joined = join::compile(q, s)?;
        if let Some(resolve) = catalog {
            for input in &mut joined.inputs {
                // SQL catalog names group resource and type into one table identifier.
                // Resolve them before the executor interprets taxonomy path segments.
                if let [_, table] = input.path.as_slice() {
                    if table.contains('.') {
                        let source = resolve(&input.path)?;
                        input.path = vec![source.cache, source.service, source.resource, source.kind];
                    }
                }
            }
        }
        plan["join"] = json!(joined);
        return Ok(json!({"collection":"events","plan":plan}));
    }
    if s.from.len() != 1 || !s.from[0].joins.is_empty() {
        return Err("Joins are not supported".into());
    }
    let TableFactor::Table {
        name: table,
        alias: None,
        args: None,
        with_hints,
        version: None,
        partitions,
        ..
    } = &s.from[0].relation
    else {
        return Err("Expected a registered table".into());
    };
    if s.from[0].relation.to_string() != table.to_string()
        || !with_hints.is_empty()
        || !partitions.is_empty()
    {
        return Err("Unsupported table clause".into());
    }
    let parts = table
        .0
        .iter()
        .map(|p| {
            let i = p.as_ident().ok_or("Table functions are not supported")?;
            Ok(if i.quote_style.is_some() {
                i.value.clone()
            } else {
                i.value.to_lowercase()
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    if parts.len() == 1 && parts[0] == "summaries" { return Err("Unknown query source".into()); }
    let generic = parts.len() == 1 && parts[0] == "events";
    let target = if generic {
        None
    } else {
        Some(
            catalog.ok_or("Qualified tables require a registered taxonomy")?(&parts)?,
        )
    };
    let source = if generic { parts[0].as_str() } else { "events" };
    let ordered_fields = fields(target.as_ref())?;
    let names:HashSet<_>=ordered_fields.iter().cloned().collect();
    let Relational{selection,group_by}=grouped::bind_select(s,q.order_by.as_ref(),&names,&ordered_fields,&mut plan)?;
    plan["filters"] = json!([]);
    plan["order"] = json!("asc");
    if let Some(target) = target {
        plan["table"] = json!(target);
    }
    if let Some(e) = &s.selection {
        plan["predicate"] = truth(e, &names)?.0
    }
    if let Some(order) = &q.order_by && group_by.is_none() {
        let OrderByKind::Expressions(v) = &order.kind else {
            return Err("Unsupported ordering".into());
        };
        if v.len() != 1
            || order.interpolate.is_some()
            || v[0].options.nulls_first.is_some()
            || v[0].with_fill.is_some()
            || matches!(v[0].options.sort, Some(OrderBySort::Using(_)))
            || source != "events"
            || group_by.is_some()
        {
            return Err("Expected one ascending or descending field on event rows".into());
        }
        let requested = name(&v[0].expr)?;
        let field = if execution {
            // SQL gives an output alias precedence over an input column of the same name.
            if let Some(column) = selection.iter().find(|column| column.alias == requested) {
                if column.cast.is_some() {
                    return Err("Ordering by a cast result is not supported".into());
                }
                column.field.as_deref().ok_or("Expected an event field")?
            } else if names.contains(&requested) {
                &requested
            } else if requested == "timestamp" && names.contains("@time") {
                "@time"
            } else {
                return Err(format!("Unknown sort field {requested}"));
            }
        } else if requested == "timestamp" {
            "timestamp"
        } else {
            return Err("Only event timestamp ordering is supported in this view".into());
        };
        plan["order"] = json!(if matches!(v[0].options.sort, Some(OrderBySort::Desc)) {
            "desc"
        } else {
            "asc"
        });
        if execution { plan["orderBy"] = json!({"field":field,"direction":plan["order"]}); }
    }
    plan["relational"] = json!(Relational { selection, group_by });
    Ok(json!({"collection":source,"plan":plan}))
}


#[cfg(test)]
mod tests {
    use super::*;
    use crate::relational::{Num, matches};
    fn fields() -> Vec<String> {
        ["time", "timestamp", "value", "region", "bucket", "count"]
            .map(str::to_owned)
            .to_vec()
    }
    #[test]
    fn executable_order_uses_the_registered_field() {
        let fields = ["time", "sensor", "@time"].map(str::to_owned);
        for (query, field, direction) in [
            (r#"SELECT * FROM events ORDER BY "time" ASC"#, "time", "asc"),
            ("SELECT * FROM events ORDER BY timestamp DESC", "@time", "desc"),
            ("SELECT sensor AS time FROM events ORDER BY time DESC", "sensor", "desc"),
        ] {
            let plan = parse_execution(query, &fields, None, true).unwrap();
            assert_eq!(plan["plan"]["orderBy"], json!({"field":field,"direction":direction}));
        }
        assert!(parse_execution("SELECT * FROM events ORDER BY missing", &fields, None, true).is_err());
    }
    #[test]
    fn aggregate_groups_and_projections() {
        assert_eq!(parse("SELECT COUNT(*) FROM events", &fields()).unwrap()["plan"]["relational"]["groupBy"], json!([]));
        assert!(parse("SELECT region, COUNT(*) FROM events", &fields()).unwrap_err().contains("must appear in GROUP BY"));
        let p=parse("SELECT region, COUNT(*), SUM(value), MIN(value), MAX(value), AVG(value) FROM events GROUP BY region",&fields()).unwrap();
        assert_eq!(p["plan"]["relational"]["groupBy"], json!(["region"]));
        assert_eq!(
            p["plan"]["relational"]["selection"]
                .as_array()
                .unwrap()
                .len(),
            6
        );
        assert!(parse("SELECT value FROM events", &fields()).is_ok());
        assert!(parse("SELECT * FROM events", &fields()).is_ok());
    }
    #[test]
    fn equivalent_predicates_share_the_execution_plan() {
        let predicate = |expression: &str| parse(
            &format!("SELECT * FROM events WHERE {expression}"), &fields(),
        ).unwrap()["plan"]["predicate"].clone();
        assert_eq!(predicate("0 < value"), predicate("value > 0"));
        assert_eq!(predicate("-2 >= value"), predicate("value <= -2"));
        assert_eq!(predicate("region LIKE '%East%'"),
            predicate("POSITION('East' IN region COLLATE \"C\") > 0"));
        assert_eq!(predicate("region ILIKE '%East%'"), predicate("POSITION('East' IN region) > 0"));
        for pattern in ["'E_st'", "'%a%b%'", "'%suffix'"] {
            assert!(parse(&format!("SELECT * FROM events WHERE region LIKE {pattern}"), &fields()).is_err());
        }
    }
    #[test]
    fn unsupported_clauses_never_disappear() {
        for q in [
            "SELECT * FROM summaries",
            "SELECT bucket, SUM(count) FROM summaries GROUP BY bucket",
            "SELECT * FROM events JOIN summaries ON events.time=summaries.bucket",
            "SELECT value, COUNT(*) FROM events GROUP BY region",
            "SELECT SUM(value) FROM events GROUP BY ()",
            "SELECT * FROM events LIMIT 10",
            "SELECT * FROM events ORDER BY timestamp USING >",
            "SELECT * FROM events; SELECT * FROM summaries",
            "SELECT * FROM events FOR UPDATE",
        ] {
            assert!(parse(q, &fields()).is_err(), "{q}");
        }
    }
    #[test]
    fn null_unknown_is_not_inverted() {
        let p = parse("SELECT * FROM events WHERE NOT(value = NULL)", &fields()).unwrap();
        for row in [
            json!({"values":{"value":1}}),
            json!({"values":{"value":null}}),
            json!({"count":1,"measures":{"value":{"count":0,"nulls":0}}}),
        ] {
            assert!(!matches(&row, &p["plan"]["predicate"]).unwrap());
        }
    }
    #[test]
    fn membership_and_ranges_preserve_unknown_under_negation() {
        for (clause, expected) in [
            ("value IN (1,NULL,3)",vec![1,3]),("value NOT IN (1,NULL,3)",vec![]),
            ("value BETWEEN NULL AND 2",vec![]),("value NOT BETWEEN NULL AND 2",vec![3]),
            ("NOT(value NOT BETWEEN 1 AND 2)",vec![1,2]),
        ] {
            let p=parse(&format!("SELECT * FROM events WHERE {clause}"),&fields()).unwrap();
            for v in [Json::Null,json!(1),json!(2),json!(3)]{
                let row=json!({"values":{"value":v}});
                assert_eq!(matches(&row,&p["plan"]["predicate"]).unwrap(),v.as_i64().is_some_and(|n|expected.contains(&n)),"{clause} with {v}");
            }
        }
    }
    #[test]
    fn exact_numeric_comparison() {
        assert!(
            Num::Int(9_007_199_254_740_993)
                .cmp(Num::Float(9_007_199_254_740_992.0))
                .is_gt()
        );
        assert!(Num::Int(-1).cmp(Num::Float(-1.5)).is_gt());
        assert!(
            Num::Int(i128::MAX)
                .cmp(Num::Float(i128::MAX as f64))
                .is_lt()
        );
    }
}
