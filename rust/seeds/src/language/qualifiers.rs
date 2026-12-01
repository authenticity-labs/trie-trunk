//! SQL table aliases and column qualifiers.
use super::*;
/// Resolve single-relation qualifiers before lowering field expressions.
pub fn normalize_alias(q: &mut Query) -> Result<(), String> {
    let SetExpr::Select(s) = q.body.as_mut() else {
        return Ok(());
    };
    let [from] = s.from.as_mut_slice() else {
        return Ok(());
    };
    if !from.joins.is_empty() {
        return Ok(());
    }
    let TableFactor::Table { alias, name, .. } = &mut from.relation else {
        return Ok(());
    };
    let qualifier = if let Some(a) = alias.take() {
        if !a.columns.is_empty() || a.at.is_some() {
            return Err("Unsupported table alias modifier".into());
        }
        a.name
    } else if let Some(t) = name.0.last().and_then(|p| p.as_ident()) {
        t.clone()
    } else {
        return Ok(());
    };
    let qualifier = join::ident(&qualifier);
    for item in &mut s.projection {
        if let SelectItem::QualifiedWildcard(
            SelectItemQualifiedWildcardKind::ObjectName(path),
            opts,
        ) = item
        {
            if path.0.len() != 1
                || path.0[0]
                    .as_ident()
                    .is_none_or(|i| join::ident(i) != qualifier)
            {
                return Err(format!("Unknown wildcard qualifier {path}"));
            }
            *item = SelectItem::Wildcard(opts.clone());
        }
    }
    let flow = visit_expressions_mut(q, |e| {
        if let Expr::CompoundIdentifier(parts) = e {
            if let [a, f] = parts.as_slice()
                && join::ident(a) == qualifier
            {
                *e = Expr::Identifier(f.clone());
            } else {
                return std::ops::ControlFlow::Break(format!("Unknown column qualifier in {e}"));
            }
        }
        std::ops::ControlFlow::Continue(())
    });
    flow.break_value().map_or(Ok(()), Err)
}
