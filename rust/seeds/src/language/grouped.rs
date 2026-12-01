//! Bind aggregate calls and output references to dataset columns.
use super::*;
use crate::relational::Aggregate;
pub(super) fn selection(
    e: &Expr,
    alias: Option<String>,
    names: &HashSet<String>,
) -> Result<Selection, String> {
    let (field, function, cast, filter) = if let Expr::Function(f) = e {
        let mut op = Aggregate::from_sql(&f.name.to_string().to_lowercase())?;
        if f.over.is_some()
            || !f.within_group.is_empty()
            || f.null_treatment.is_some()
            || f.uses_odbc_syntax
            || !matches!(f.parameters, FunctionArguments::None)
        {
            return Err("Unsupported aggregate modifier".into());
        }
        let FunctionArguments::List(args) = &f.args else {
            return Err("Aggregate requires one argument".into());
        };
        if args.args.len() != 1 || !args.clauses.is_empty() {
            return Err("Aggregate requires one argument".into());
        }
        let field = match &args.args[0] {
            FunctionArg::Unnamed(FunctionArgExpr::Wildcard) if op == Aggregate::Count => None,
            FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => Some(name(e)?),
            _ => return Err("Unsupported aggregate argument".into()),
        };
        if args.duplicate_treatment == Some(DuplicateTreatment::Distinct) {
            if field.is_none() {
                return Err("COUNT DISTINCT requires a field".into());
            }
            op = op.distinct();
        }
        (field, Some(op), None, f.filter.as_deref().map(|expr| truth(expr,names).map(|p| p.0)).transpose()?)
    } else {
        let (field, cast) = operand(e)?;
        (Some(field), None, cast, None)
    };
    if let Some(n) = &field {
        if !names.contains(n) {
            return Err(format!("Unknown field {n}"));
        }
    }
    let alias = alias.unwrap_or_else(|| {
        let Expr::Function(call) = e else { return field.clone().unwrap() };
        if filter.is_some() { return e.to_string(); }
        let distinct = matches!(&call.args, FunctionArguments::List(args)
            if args.duplicate_treatment == Some(DuplicateTreatment::Distinct));
        let modifier = if distinct { "distinct " } else { "" };
        let name = call.name.to_string().to_lowercase();
        format!("{name}({modifier}{})", field.as_deref().unwrap_or("*"))
    });
    Ok(Selection {
        field,
        function,
        alias,
        cast,
        filter,
    })
}

struct Columns<'a> {
    selection: &'a mut Vec<Selection>,
    groups: &'a [String],
    fields: &'a HashSet<String>,
}

impl Columns<'_> {
    fn bind(&mut self, expr: &Expr) -> Result<usize, String> {
        if let Ok(alias) = name(expr) {
            if let Some(i) = self.selection.iter().position(|s| s.alias == alias) {
                return Ok(i);
            }
        }
        let mut column = selection(expr, None, self.fields)?;
        if column.function.is_none() && !self.groups.contains(column.field.as_ref().unwrap()) {
            return Err("Expected a grouping key or aggregate".into());
        }
        if let Some(i) = self.selection.iter().position(|s| {
            s.field == column.field && s.function == column.function && s.cast == column.cast && s.filter == column.filter
        }) {
            return Ok(i);
        }
        let i = self.selection.len();
        column.alias = format!("$group{i}");
        while self.selection.iter().any(|s| s.alias == column.alias) {
            column.alias.push('_');
        }
        self.selection.push(column);
        Ok(i)
    }
    fn having(&mut self, expr: &mut Expr) -> Result<(), String> {
        match expr {
            Expr::Function(_) | Expr::Identifier(_) => {
                let i = self.bind(expr)?;
                *expr = Expr::Identifier(Ident::with_quote('"', self.selection[i].alias.clone()));
            }
            Expr::BinaryOp { left, right, .. } => {
                self.having(left)?;
                self.having(right)?;
            }
            Expr::Nested(e)
            | Expr::IsNull(e)
            | Expr::IsNotNull(e)
            | Expr::IsTrue(e) | Expr::IsFalse(e) | Expr::IsUnknown(e)
            | Expr::IsNotTrue(e) | Expr::IsNotFalse(e) | Expr::IsNotUnknown(e)
            | Expr::UnaryOp { expr: e, .. } => self.having(e)?,
            Expr::Between {
                expr, low, high, ..
            } => {
                self.having(expr)?;
                self.having(low)?;
                self.having(high)?;
            }
            Expr::In {
                expr,
                target: InTarget::List(_),
                ..
            } => self.having(expr)?,
            _ => {}
        }
        Ok(())
    }
}

pub(super) fn finish(
    plan: &mut Json,
    selection: &mut Vec<Selection>,
    groups: &[String],
    fields: &HashSet<String>,
    having: Option<&Expr>,
    order: Option<&OrderBy>,
    distinct: bool,
) -> Result<(), String> {
    if having.is_none() && order.is_none() && !distinct {
        return Ok(());
    }
    let visible = selection.len();
    let mut columns = Columns {
        selection,
        groups,
        fields,
    };
    let mut output = json!({"visible":visible,"distinct":distinct});
    if let Some(expr) = having {
        let mut expr = expr.clone();
        columns.having(&mut expr)?;
        let names = columns.selection.iter().map(|s| s.alias.clone()).collect();
        output["having"] = truth(&expr, &names)?.0;
    }
    if let Some(order) = order {
        let OrderByKind::Expressions(keys) = &order.kind else {
            return Err("Expected result sort keys".into());
        };
        if order.interpolate.is_some() {
            return Err("Unsupported result ordering".into());
        }
        let mut sort = Vec::new();
        for key in keys {
            if key.with_fill.is_some() || matches!(key.options.sort, Some(OrderBySort::Using(_))) {
                return Err("Unsupported result ordering".into());
            }
            let i = columns.bind(&key.expr)?;
            if distinct && i >= visible {
                return Err("SELECT DISTINCT sort keys must appear in the projection".into());
            }
            let desc = matches!(key.options.sort, Some(OrderBySort::Desc));
            sort.push(json!({"column":i,"desc":desc,"nullsFirst":key.options.nulls_first.unwrap_or(desc)}));
        }
        output["order"] = json!(sort);
    }
    plan["result"] = output;
    Ok(())
}

pub(super) fn bind_select(
    s: &Select,
    order: Option<&OrderBy>,
    names: &HashSet<String>,
    ordered_fields: &[String],
    plan: &mut Json,
) -> Result<Relational, String> {
    let mut selection = vec![];
    let mut aliases = HashSet::new();
    for item in &s.projection {
        if let SelectItem::Wildcard(options) = item {
            if s.projection.len() != 1 || options.to_string() != "" {
                return Err("Use SELECT * without wildcard modifiers".into());
            }
            continue;
        }
        let (e, alias) = match item {
            SelectItem::UnnamedExpr(e) => (e, None),
            SelectItem::ExprWithAlias { expr, alias } => (expr, Some(join::ident(alias))),
            _ => return Err("Unsupported projection".into()),
        };
        let column = self::selection(e, alias, names)?;
        if !aliases.insert(column.alias.clone()) {
            return Err(format!("Duplicate result column {}", column.alias));
        }
        selection.push(column);
    }
    let groups = match &s.group_by {
        GroupByExpr::Expressions(exprs, mods) if mods.is_empty() => exprs,
        _ => return Err("Unsupported grouping clause".into()),
    };
    if selection.is_empty() && (!groups.is_empty() || s.having.is_some()) {
        return Err("Specify the grouped output columns".into());
    }
    let distinct = matches!(s.distinct, Some(Distinct::Distinct));
    if distinct && selection.is_empty() {
        let mut seen = HashSet::new();
        for field in ordered_fields
            .iter()
            .filter(|f| !f.starts_with('@') && seen.insert(f.as_str()))
            .cloned()
        {
            selection.push(Selection {
                field: Some(field.clone()),
                alias: field,
                function: None,
                cast: None,
                filter: None,
            });
        }
    }
    let aggregate = selection.iter().any(|s| s.function.is_some());
    let group_by = if groups.is_empty() {
        if distinct && !aggregate && s.having.is_none() {
            Some(selection.iter().filter_map(|s| s.field.clone()).collect())
        } else {
            (aggregate || s.having.is_some()).then(Vec::new)
        }
    } else {
        Some(groups.iter().map(name).collect::<Result<Vec<_>, _>>()?)
    };
    if group_by.is_some() && selection.iter().any(|s| s.cast.is_some()) {
        return Err("CAST projections currently require event rows without grouping".into());
    }

    if let Some(keys) = &group_by {
        finish(
            plan,
            &mut selection,
            keys,
            names,
            s.having.as_ref(),
            order,
            distinct,
        )?;
    }
    if let Some(groups) = &group_by {
        for g in groups {
            if !names.contains(g) {
                return Err(format!("Unknown group field {g}"));
            }
        }
        for s in &selection {
            if s.function.is_none() && !groups.contains(s.field.as_ref().unwrap()) {
                return Err(format!(
                    "Selected field {} must appear in GROUP BY",
                    s.alias
                ));
            }
        }
    }
    Ok(Relational {
        selection,
        group_by,
    })
}
