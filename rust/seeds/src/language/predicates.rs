//! Compile true and false conditions for SQL three-valued predicates.
use super::*;
fn cast_filter(field: &str, cast: Option<crate::cast::Spec>, op: &str, value: Json) -> Json {
    let mut p = filter(field, op, value);
    if let Some(cast) = cast {
        p["filter"]["cast"] = json!(cast);
    }
    p
}
fn filter(field: &str, op: &str, value: Json) -> Json {
    json!({"kind":"filter","filter":{"field":field,"op":op,"value":value}})
}
fn both(kind: &str, left: Json, right: Json) -> Json {
    if left == right {
        return left;
    }
    if left["kind"] == kind && (left["left"] == right || left["right"] == right) {
        return left;
    }
    if right["kind"] == kind && (right["left"] == left || right["right"] == left) {
        return right;
    }
    json!({"kind":kind,"left":left,"right":right})
}
fn null() -> Json {
    json!({"kind":"null","value":""})
}
fn literal(e: &Expr) -> Result<Json, String> {
    match e {
        Expr::TypedString(t) if matches!(t.data_type, DataType::Timestamp(_, _)) => {
            let Value::SingleQuotedString(value) = &t.value.value else {
                return Err("Expected a timestamp literal".into());
            };
            crate::cast::timestamp(value, &Default::default()).map_err(|e| e.to_string())?;
            Ok(json!({"kind":"string","value":value}))
        }
        Expr::Value(v) => match &v.value {
            Value::Number(n, _) => Ok(json!({"kind":"number","value":n})),
            Value::SingleQuotedString(s) => Ok(json!({"kind":"string","value":s})),
            Value::Boolean(b) => Ok(json!({"kind":"boolean","value":b.to_string()})),
            Value::Null => Ok(null()),
            _ => Err("Unsupported SQL literal".into()),
        },
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => {
            let mut v = literal(expr)?;
            if v["kind"] != "number" {
                return Err("Minus requires a number".into());
            }
            v["value"] = json!(format!("-{}", v["value"].as_str().unwrap()));
            Ok(v)
        }
        _ => Err("Comparisons require a field and a literal".into()),
    }
}
fn text_collation(expr: &Expr) -> Result<(&Expr, bool), String> {
    match expr {
        Expr::Collate { expr, collation } if collation.to_string() == "\"C\"" => Ok((expr, true)),
        Expr::Collate { collation, .. } => Err(format!("Unsupported collation {collation}")),
        _ => Ok((expr, false)),
    }
}

fn text_filter(field: &str, op: &str, value: Json, case_sensitive: bool) -> Json {
    let mut predicate = filter(field, op, value);
    if case_sensitive {
        predicate["filter"]["caseSensitive"] = true.into();
    }
    predicate
}

// Carry both true and false conditions. NOT swaps them, so NULL/absent never
// becomes true merely because a Boolean result was inverted in the older host.
pub(super) fn truth(e: &Expr, fields: &HashSet<String>) -> Result<(Json, Json), String> {
    let checked = |e: &Expr| -> Result<(String, Option<crate::cast::Spec>), String> {
        let (n, cast) = operand(e)?;
        if !fields.contains(&n) {
            return Err(format!("Unknown field {n}"));
        }
        Ok((n, cast))
    };
    match e {
        Expr::Nested(e) => truth(e, fields),
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => {
            let lower = comparison(expr, BinaryOperator::GtEq, low, fields)?;
            let upper = comparison(expr, BinaryOperator::LtEq, high, fields)?;
            let yes = both("and", lower.0, upper.0);
            let no = both("or", lower.1, upper.1);
            Ok(if *negated { (no, yes) } else { (yes, no) })
        }
        Expr::In {
            expr,
            target: InTarget::List(list),
            negated,
            global: false,
        } => {
            let (yes, no) = membership(expr, list, fields)?;
            Ok(if *negated { (no, yes) } else { (yes, no) })
        }
        Expr::Like {
            negated,
            any: false,
            expr,
            pattern,
            escape_char: None,
        }
        | Expr::ILike {
            negated,
            any: false,
            expr,
            pattern,
            escape_char: None,
        } => {
            let (expr, _) = text_collation(expr)?;
            let case_sensitive = matches!(e, Expr::Like { .. });
            let (field, cast) = checked(expr)?;
            let pattern = literal(pattern)?;
            let text = pattern["value"].as_str().ok_or("Expected a text pattern")?;
            if cast.is_some() || pattern["kind"] != "string" {
                return Err("LIKE requires stored text and a string literal".into());
            }
            let (op, term) = if let Some(core) = text.strip_suffix('%') {
                match core.strip_prefix('%') {
                    Some(term) => ("contains", term),
                    None => ("prefix", core),
                }
            } else {
                ("==", text)
            };
            if term.contains(['%', '_', '\\']) {
                return Err("Use literal text, a prefix%, or a %substring%".into());
            }
            let yes = text_filter(&field, op, json!({"kind":"string","value":term}), case_sensitive);
            let no = both(
                "and",
                filter(&field, "!=", null()),
                json!({"kind":"not","value":yes}),
            );
            Ok(if *negated { (no, yes) } else { (yes, no) })
        }
        Expr::Identifier(_) => comparison(e, BinaryOperator::Eq, &Expr::Value(Value::Boolean(true).into()), fields),
        Expr::IsTrue(inner) | Expr::IsNotTrue(inner) | Expr::IsFalse(inner) | Expr::IsNotFalse(inner)
        | Expr::IsUnknown(inner) | Expr::IsNotUnknown(inner) => {
            let (yes, no) = truth(inner, fields)?;
            let condition = match e {
                Expr::IsTrue(_) | Expr::IsNotTrue(_) => yes,
                Expr::IsFalse(_) | Expr::IsNotFalse(_) => no,
                _ => json!({"kind":"not","value":both("or", yes, no)}),
            };
            let inverse = json!({"kind":"not","value":condition});
            Ok(if matches!(e, Expr::IsNotTrue(_) | Expr::IsNotFalse(_) | Expr::IsNotUnknown(_)) {
                (inverse, condition)
            } else {
                (condition, inverse)
            })
        }
        Expr::UnaryOp {
            op: UnaryOperator::Not,
            expr,
        } => {
            let (t, f) = truth(expr, fields)?;
            Ok((f, t))
        }
        Expr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
        } => {
            let (a, b) = truth(left, fields)?;
            let (c, d) = truth(right, fields)?;
            Ok((both("and", a, c), both("or", b, d)))
        }
        Expr::BinaryOp {
            left,
            op: BinaryOperator::Or,
            right,
        } => {
            let (a, b) = truth(left, fields)?;
            let (c, d) = truth(right, fields)?;
            Ok((both("or", a, c), both("and", b, d)))
        }
        Expr::IsNull(e) => {
            let (n, cast) = checked(e)?;
            Ok((
                cast_filter(&n, cast, "==", null()),
                cast_filter(&n, cast, "!=", null()),
            ))
        }
        Expr::IsNotNull(e) => {
            let (n, cast) = checked(e)?;
            Ok((
                cast_filter(&n, cast, "!=", null()),
                cast_filter(&n, cast, "==", null()),
            ))
        }
        Expr::BinaryOp { left, op, right } => {
            if let Expr::Position { expr, r#in } = left.as_ref() {
                let (operand, case_sensitive) = text_collation(r#in)?;
                let (field, cast) = checked(operand)?;
                let text = literal(expr)?;
                if cast.is_some()
                    || text["kind"] != "string"
                    || *op != BinaryOperator::Gt
                    || literal(right)? != json!({"kind":"number","value":"0"})
                {
                    return Err(
                        "Use POSITION('text' IN field) > 0 for a substring comparison".into(),
                    );
                }
                let contains = text_filter(&field, "contains", text, case_sensitive);
                let no = both(
                    "and",
                    filter(&field, "!=", null()),
                    json!({"kind":"not","value":contains}),
                );
                return Ok((contains, no));
            }
            let (operand, case_sensitive) = text_collation(left)?;
            let (n, cast) = checked(operand)?;
            let (yes, no) = match op {
                BinaryOperator::Eq => ("==", "!="),
                BinaryOperator::NotEq => ("!=", "=="),
                BinaryOperator::Gt => (">", "<="),
                BinaryOperator::GtEq => (">=", "<"),
                BinaryOperator::Lt => ("<", ">="),
                BinaryOperator::LtEq => ("<=", ">"),
                _ => return Err("Unsupported SQL comparison".into()),
            };
            if matches!(right.as_ref(), Expr::Identifier(_)) {
                if cast.is_some() || case_sensitive { return Err("Field comparisons require uncast operands with default collation".into()); }
                let (rhs, _) = checked(right)?;
                let operand = json!({"kind":"field", "value": rhs});
                let valued = both("and", filter(&n, "!=", null()), filter(&rhs, "!=", null()));
                return Ok((both("and", valued.clone(), filter(&n, yes, operand.clone())),
                           both("and", valued, filter(&n, no, operand))));
            }
            let v = literal(right)?;
            if case_sensitive
                && (cast.is_some() || v["kind"] != "string" || !matches!(yes, "==" | "!="))
            {
                return Err("C collation requires text equality or inequality".into());
            }
            let present = cast_filter(&n, cast, "!=", null());
            if v["kind"] == "null" {
                let never = both("and", present, cast_filter(&n, cast, "==", null()));
                return Ok((never.clone(), never));
            }
            if cast.is_some() {
                return Ok((
                    cast_filter(&n, cast, yes, v.clone()),
                    cast_filter(&n, cast, no, v),
                ));
            }
            Ok((
                both(
                    "and",
                    present.clone(),
                    text_filter(&n, yes, v.clone(), case_sensitive),
                ),
                both("and", present, text_filter(&n, no, v, case_sensitive)),
            ))
        }
        _ => Err("Unsupported WHERE expression".into()),
    }
}

fn comparison(
    field: &Expr,
    op: BinaryOperator,
    value: &Expr,
    fields: &HashSet<String>,
) -> Result<(Json, Json), String> {
    truth(
        &Expr::BinaryOp {
            left: Box::new(field.clone()),
            op,
            right: Box::new(value.clone()),
        },
        fields,
    )
}

// Keep IN lists balanced for planners and serializers with bounded recursion.
fn membership(
    field: &Expr,
    list: &[Expr],
    fields: &HashSet<String>,
) -> Result<(Json, Json), String> {
    match list {
        [] => Err("IN requires at least one literal".into()),
        [value] => comparison(field, BinaryOperator::Eq, value, fields),
        _ => {
            let (left, right) = list.split_at(list.len() / 2);
            let a = membership(field, left, fields)?;
            let b = membership(field, right, fields)?;
            Ok((both("or", a.0, b.0), both("and", a.1, b.1)))
        }
    }
}

/// Canonicalize reversible comparisons before both time-window extraction and predicate binding.
pub(super) fn normalize_comparisons(q: &mut Query) {
    let _ = visit_expressions_mut(q, |e| {
        if let Expr::BinaryOp { left, op, right } = e
            && matches!(right.as_ref(), Expr::Identifier(_) | Expr::CompoundIdentifier(_) | Expr::Cast { .. } | Expr::Collate { .. })
            && matches!(left.as_ref(), Expr::Value(_) | Expr::TypedString(_) | Expr::UnaryOp { op: UnaryOperator::Minus, .. })
        {
            let reversed = match op {
                BinaryOperator::Gt => BinaryOperator::Lt,
                BinaryOperator::GtEq => BinaryOperator::LtEq,
                BinaryOperator::Lt => BinaryOperator::Gt,
                BinaryOperator::LtEq => BinaryOperator::GtEq,
                BinaryOperator::Eq | BinaryOperator::NotEq => op.clone(),
                _ => return std::ops::ControlFlow::Continue(()),
            };
            std::mem::swap(left, right);
            *op = reversed;
        }
        std::ops::ControlFlow::<()>::Continue(())
    });
}
