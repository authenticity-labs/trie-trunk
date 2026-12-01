//! Bind positive SQL clock comparisons before opening the native hour readers.
use super::*;
use data_seeds::{Compare, SeedDefinition, cast::Context};
use std::ops::Range;

pub(super) fn extract(
    table: &Table,
    predicate: &mut Option<Expr>,
    zone: &str,
) -> Result<Range<u64>> {
    let Some(expr) = predicate.as_ref() else {
        return Ok(0..u64::MAX);
    };
    let context = Context {
        timezone: zone.into(),
        ..Default::default()
    };
    let mut window = 0..u64::MAX;
    let residual = narrow(expr, &table.clocks, &context, &mut window)?;
    // A contradictory predicate still needs normal SQL empty/aggregate semantics.
    // Retain it and visit at most one millisecond.
    if window.is_empty() || window.start >= (1u64 << 48) {
        return Ok(0..1);
    }
    *predicate = residual;
    if window.end != u64::MAX {
        window.end = window.end.min(1u64 << 48);
    }
    Ok(window)
}

fn narrow(
    expr: &Expr,
    definitions: &[Arc<SeedDefinition>],
    context: &Context,
    window: &mut Range<u64>,
) -> Result<Option<Expr>> {
    if let Expr::Nested(inner) = expr {
        return Ok(
            narrow(inner, definitions, context, window)?.map(|rest| Expr::Nested(Box::new(rest)))
        );
    }
    if let Expr::Between {
        expr: field,
        low,
        high,
        negated: false,
    } = expr
    {
        let comparison = |op, bound: &Box<Expr>| Expr::BinaryOp {
            left: field.clone(),
            op,
            right: bound.clone(),
        };
        return narrow(
            &Expr::BinaryOp {
                left: Box::new(comparison(BinaryOperator::GtEq, low)),
                op: BinaryOperator::And,
                right: Box::new(comparison(BinaryOperator::LtEq, high)),
            },
            definitions,
            context,
            window,
        );
    }
    if let Expr::BinaryOp { left, op, right } = expr {
        if *op == BinaryOperator::And {
            let left = narrow(left, definitions, context, window)?;
            let right = narrow(right, definitions, context, window)?;
            return Ok(match (left, right) {
                (Some(a), Some(b)) => Some(Expr::BinaryOp {
                    left: Box::new(a),
                    op: op.clone(),
                    right: Box::new(b),
                }),
                (a, b) => a.or(b),
            });
        }
        if let Expr::Identifier(field) = left.as_ref() {
            let value = match right.as_ref() {
                Expr::Value(v) => v,
                Expr::TypedString(t)
                    if matches!(t.data_type, sqlparser::ast::DataType::Timestamp(_, _)) =>
                {
                    &t.value
                }
                _ => return Ok(Some(expr.clone())),
            };
            let op = match op {
                BinaryOperator::Eq => Compare::Eq,
                BinaryOperator::Lt => Compare::Lt,
                BinaryOperator::LtEq => Compare::Le,
                BinaryOperator::Gt => Compare::Gt,
                BinaryOperator::GtEq => Compare::Ge,
                _ => return Ok(Some(expr.clone())),
            };
            let (Value::Number(text, _) | Value::SingleQuotedString(text)) = &value.value else {
                return Ok(Some(expr.clone()));
            };
            let mut common = None;
            for definition in definitions {
                let Some(range) = definition.exact_clock_range(&field.value, op, text, context)?
                else {
                    return Ok(Some(expr.clone()));
                };
                if common.as_ref().is_some_and(|r| r != &range) {
                    return Ok(Some(expr.clone()));
                }
                common = Some(range);
            }
            if let Some(range) = common {
                window.start = window.start.max(range.start);
                window.end = window.end.min(range.end);
                return Ok(None);
            }
        }
    }
    Ok(Some(expr.clone()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use data_seeds::{Field, doc};

    fn definition(name: &str, clock: &str) -> Arc<SeedDefinition> {
        let document = doc::new(name)
            .field(Field::new("time").r#type("uint").size(6).annotation(clock))
            .field(
                Field::new("reported")
                    .r#type("uint")
                    .size(6)
                    .annotation("@timestamp(ms)"),
            )
            .field(Field::new("site").r#type("tstr"))
            .sign()
            .unwrap();
        SeedDefinition::prescribe(&document).unwrap()
    }

    fn bound(sql: &str, defs: &[Arc<SeedDefinition>]) -> (Range<u64>, Option<String>) {
        let query = format!("SELECT * FROM events WHERE {sql}");
        let statements = data_seeds::language::statements(&PostgreSqlDialect {}, &query).unwrap();
        let Statement::Query(query) = &statements[0] else {
            panic!()
        };
        let SetExpr::Select(s) = query.body.as_ref() else {
            panic!()
        };
        let mut range = 0..u64::MAX;
        let rest = narrow(
            s.selection.as_ref().unwrap(),
            defs,
            &Context::default(),
            &mut range,
        )
        .unwrap();
        (range, rest.map(|e| e.to_string()))
    }

    #[test]
    fn only_remove_equivalent_registered_clock_conjuncts() {
        let defs = [definition("v1", "@time"), definition("v2", "@time(ms)")];
        let (range, rest) = bound(
            "time > 9 AND (site = 'a' OR site = 'b') AND time <= 19",
            &defs,
        );
        assert_eq!(range, 10..20);
        assert_eq!(rest.as_deref(), Some("(site = 'a' OR site = 'b')"));
        assert_eq!(
            bound("time = '1970-01-01T00:00:01Z'", &defs),
            (1000..1001, None)
        );
        assert_eq!(
            bound(
                "time BETWEEN TIMESTAMP '1970-01-01 00:00:01' AND TIMESTAMP '1970-01-01 00:00:02'",
                &defs
            ),
            (1000..2001, None)
        );
        for predicate in [
            "time NOT BETWEEN 5 AND 10",
            "reported >= 10",
            "time < 10 OR time > 30",
            "NOT (time = 10)",
        ] {
            let (range, rest) = bound(predicate, &defs);
            assert_eq!(range, 0..u64::MAX);
            assert!(rest.is_some());
        }
        let changed = [defs[0].clone(), definition("different", "@timestamp(ms)")];
        assert_eq!(bound("time > 10", &changed).0, 0..u64::MAX);
    }
}
