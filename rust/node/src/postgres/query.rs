//! Bind SQL relation names to registered event sources before shared SQL planning.
use super::{
    catalog::{Catalog, Table},
    *,
};
use serde_json::json;
use sqlparser::{ast::*, dialect::PostgreSqlDialect};
use std::ops::ControlFlow;

mod statement;
mod window;
pub(super) use statement::{Input, Parser, Prepared};

pub type Columns = Vec<(String, Type)>;
pub enum Rows {
    Catalog(std::vec::IntoIter<Vec<Option<String>>>),
    Aggregate {
        branches: Vec<u16>,
        plan: serde_json::Value,
        window: std::ops::Range<u64>,
        offset: usize,
        limit: Option<usize>,
        cancel: Arc<AtomicBool>,
    },
    Scan(data_seeds::Cursor),
    Join(data_seeds::relational::join::Join),
    Describe,
}
pub struct Output {
    pub columns: Columns,
    pub keys: Vec<String>,
    pub rows: Rows,
    pub skip: usize,
}

fn parts(n: &ObjectName) -> Vec<String> {
    n.0.iter()
        .filter_map(|i| i.as_ident())
        .map(|i| {
            if i.quote_style.is_some() {
                i.value.clone()
            } else {
                i.value.to_lowercase()
            }
        })
        .collect()
}
fn relation(t: &mut TableFactor, cat: &Catalog, join: bool) -> Result<Arc<Table>> {
    let TableFactor::Table { name, alias, .. } = t else {
        return Err("Expected a registered table".into());
    };
    let parts = parts(name);
    let (schema, table) = match parts.as_slice() {
        [t] => (cat.schema(), t),
        [s, t] => (s.as_str(), t),
        _ => return Err("Expected schema.table in the connected cache".into()),
    };
    let t = cat
        .tables
        .get(&(schema.to_owned(), table.clone()))
        .ok_or_else(|| format!("Unknown event table {schema}.{table}"))?;
    if alias.is_none() {
        *alias = Some(TableAlias {
            explicit: true,
            name: Ident::with_quote('"', table),
            columns: Vec::new(),
            at: None,
        });
    }
    *name = if join {
        ObjectName::from(
            t.path
                .iter()
                .map(|s| Ident::with_quote('"', s))
                .collect::<Vec<_>>(),
        )
    } else {
        ObjectName::from(Ident::new("events"))
    };
    Ok(t.clone())
}
fn page(e: &Expr) -> Result<usize> {
    let Expr::Value(v) = e else {
        return Err("Expected a nonnegative LIMIT or OFFSET".into());
    };
    let text = match &v.value {
        Value::Number(s, _) | Value::SingleQuotedString(s) => s,
        _ => return Err("Invalid pagination".into()),
    };
    Ok(text
        .parse::<usize>()
        .map_err(|_| "Expected a nonnegative LIMIT or OFFSET")?)
}

fn dataset_columns(
    plan: &serde_json::Value,
    field: impl Fn(&str) -> Result<Type>,
) -> Result<Vec<(String, Type)>> {
    let mut columns = Vec::new();
    for s in plan["relational"]["selection"]
        .as_array()
        .ok_or("Missing aggregate selection")?
        .iter()
        .take(plan["result"]["visible"].as_u64().unwrap_or(u64::MAX) as usize)
    {
        let ty = match s["function"].as_str() {
            Some("count" | "count_distinct") => Type::INT8,
            Some("avg" | "avg_distinct") => Type::FLOAT8,
            Some("bool_and" | "bool_or") => {
                if field(s["field"].as_str().ok_or("Missing boolean field")?)? != Type::BOOL {
                    return Err("Boolean aggregates require a boolean field".into());
                }
                Type::BOOL
            }
            op => {
                let ty = field(s["field"].as_str().ok_or("Missing aggregate field")?)?;
                if matches!(op, Some("sum" | "sum_distinct")) {
                    if matches!(ty, Type::FLOAT4 | Type::FLOAT8) {
                        Type::FLOAT8
                    } else {
                        Type::NUMERIC
                    }
                } else {
                    ty
                }
            }
        };
        columns.push((
            s["alias"].as_str().ok_or("Missing result name")?.to_owned(),
            ty,
        ));
    }
    Ok(columns)
}

pub fn prepare(
    node: &Node,
    db: &str,
    zone: &str,
    pid: i32,
    sql: Input,
    params: &[Option<String>],
    describe: bool,
    active: &Arc<Active>,
) -> Result<Output> {
    let catalog = Catalog::read(node, db)?;
    let statement::Bound {
        mut query,
        left,
        right,
    } = match sql.resolve(&catalog)? {
        statement::Execution::Metadata(query) => {
            return super::metadata::select(&catalog, db, pid, query, params, describe, active);
        }
        statement::Execution::Events(bound) => bound,
    };
    let flow = visit_expressions_mut(&mut query, |expr| {
        if let Expr::Value(v) = expr {
            if let Value::Placeholder(p) = &v.value {
                let Some(i) = p
                    .strip_prefix('$')
                    .and_then(|n| n.parse::<usize>().ok())
                    .and_then(|n| n.checked_sub(1))
                else {
                    return ControlFlow::Break("Invalid parameter");
                };
                v.value = match params.get(i) {
                    Some(Some(s)) => Value::SingleQuotedString(s.clone()),
                    Some(None) => Value::Null,
                    None if describe => Value::Number("0".into(), false),
                    None => return ControlFlow::Break("Missing parameter"),
                };
            }
        }
        ControlFlow::Continue(())
    });
    if let ControlFlow::Break(msg) = flow {
        return Err(msg.into());
    }
    let (limit, offset) = match query.limit_clause.take() {
        None => (None, 0),
        Some(LimitClause::LimitOffset {
            limit,
            offset,
            limit_by,
        }) if limit_by.is_empty() => (
            limit.as_ref().map(page).transpose()?,
            offset
                .as_ref()
                .map(|o| page(&o.value))
                .transpose()?
                .unwrap_or(0),
        ),
        _ => return Err("Unsupported pagination".into()),
    };
    let join = right.is_some();
    let left = left.as_ref();
    let right = right.as_deref();
    let SetExpr::Select(select) = query.body.as_mut() else {
        unreachable!()
    };
    let window = if join || left.current || describe {
        0..u64::MAX
    } else {
        window::extract(left, &mut select.selection, zone)?
    };
    let mut prepared = data_seeds::language::prepare_ast(&mut query, &left.query_fields)?;
    let mut sql_plan = prepared["plan"].take();
    if left.current && !join {
        sql_plan["source"] = json!("current");
    }
    let plan = &sql_plan;
    let mut columns = vec![];
    let mut keys = vec![];
    let field = |table: &Table, name: &str| -> Result<Type> {
        Ok(table
            .fields
            .iter()
            .chain(&table.selectors)
            .find(|(n, _)| n == name)
            .ok_or_else(|| format!("Unknown column {name}"))?
            .1
            .clone())
    };
    let rows = if let Some(right) = right {
        let plan: data_seeds::relational::join::Plan =
            serde_json::from_value(plan["join"].clone())?;
        let tables = [left, right];
        if plan.columns.is_empty() {
            for (table, input) in tables.iter().zip(&plan.inputs) {
                for (name, ty) in &table.fields {
                    columns.push((format!("{}.{name}", input.alias), ty.clone()));
                }
            }
        } else {
            for c in &plan.columns {
                columns.push((c.name.clone(), field(tables[c.side.index()], &c.field)?));
            }
        }
        if let Some(dataset) = &plan.dataset
            && dataset["relational"]["selection"]
                .as_array()
                .is_some_and(|s| !s.is_empty())
        {
            let inputs = columns;
            columns = dataset_columns(dataset, |name| {
                inputs
                    .iter()
                    .find(|(n, _)| n == name)
                    .map(|(_, t)| t.clone())
                    .ok_or_else(|| format!("Unknown join column {name}").into())
            })?;
        }
        keys.extend(columns.iter().map(|c| c.0.clone()));
        let take = limit
            .map(|n| n.checked_add(offset).ok_or("Join page exceeds range"))
            .transpose()?;
        if describe {
            Rows::Describe
        } else {
            let context = data_seeds::cast::Context {
                timezone: zone.into(),
                ..Default::default()
            };
            Rows::Join(node.join(&left.branches, 0, u64::MAX, &plan, take, &context)?)
        }
    } else if left.current || !plan["relational"]["groupBy"].is_null() {
        columns = dataset_columns(plan, |name| field(left, name))?;
        if columns.is_empty() && left.current {
            columns = left.fields.clone();
        }
        if describe {
            Rows::Describe
        } else {
            Rows::Aggregate {
                branches: left.branches.clone(),
                plan: plan.clone(),
                window,
                offset,
                limit,
                cancel: Arc::default(),
            }
        }
    } else {
        let mut request = json!({"offset":offset,"context":{"timezone":zone}});
        if let Some(n) = limit {
            request["limit"] = json!(n);
        }
        let aliases = crate::sql::rows(plan, &mut request)?;
        if aliases.is_empty() {
            columns = left.fields.clone();
            keys = left.fields.iter().map(|(name, _)| name.clone()).collect();
            request["select"] = json!(keys);
        } else {
            for ((key, alias), selection) in aliases
                .into_iter()
                .zip(plan["relational"]["selection"].as_array().unwrap())
            {
                let ty = match selection.get("cast").filter(|cast| !cast.is_null()) {
                    Some(cast) => catalog::cast_type(serde_json::from_value(cast.clone())?)?,
                    None => field(left, &key)?,
                };
                columns.push((alias, ty));
                keys.push(key);
            }
        }
        if describe {
            Rows::Describe
        } else {
            Rows::Scan(
                node.query_many(
                    &left.branches,
                    window.start,
                    window.end,
                    data_seeds::request::query(&request)?,
                )?
                .0,
            )
        }
    };
    Ok(Output {
        columns,
        keys,
        rows,
        skip: if join { offset } else { 0 },
    })
}
