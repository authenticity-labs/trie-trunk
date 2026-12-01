//! Share each distinct aggregate predicate across its SELECT and HAVING uses.
use super::{Json, Row, Selection, matches_row};
use crate::{Predicate, SeedDefinition, SeedView, cast::Context, query::Expression};
use std::{collections::BTreeSet, sync::Arc};

pub(super) struct AggregateFilters {
    slots: Vec<Option<usize>>,
    expressions: Vec<Json>,
    predicates: Vec<Predicate>,
    fields: BTreeSet<String>,
    bound: Option<(Arc<SeedDefinition>, Vec<Expression>)>,
}

impl AggregateFilters {
    pub(super) fn new(selection: &[Selection]) -> Result<Self, String> {
        let mut filters = Self {
            slots: Vec::new(),
            expressions: Vec::new(),
            predicates: Vec::new(),
            fields: BTreeSet::new(),
            bound: None,
        };
        for column in selection {
            let Some(expr) = &column.filter else {
                filters.slots.push(None);
                continue;
            };
            if column.function.is_none() {
                return Err("FILTER requires an aggregate".into());
            }
            // All field aggregates skip absent and null operands already.
            let condition = &expr["filter"];
            if let Some(field) = column.field.as_deref()
                && condition["field"] == field
                && condition["op"] == "!="
                && condition["value"]["kind"] == "null"
                && condition.get("cast").is_none()
            {
                filters.slots.push(None);
                continue;
            }
            let index = if let Some(i) = filters.expressions.iter().position(|p| p == expr) {
                i
            } else {
                let p = crate::request::language_predicate(expr)
                    .and_then(|p| crate::request::predicate(&p))
                    .map_err(|e| e.to_string())?;
                collect_fields(expr, &mut filters.fields);
                filters.predicates.push(true_rows(p));
                filters.expressions.push(expr.clone());
                filters.expressions.len() - 1
            };
            filters.slots.push(Some(index));
        }
        Ok(filters)
    }

    pub(super) fn is_empty(&self) -> bool {
        self.predicates.is_empty()
    }
    pub(super) fn fields(&self) -> impl Iterator<Item = String> + '_ {
        self.fields.iter().cloned()
    }
    pub(super) fn slot(&self, column: usize) -> Option<usize> {
        self.slots[column]
    }
    pub(super) fn accepts(&self, column: usize, results: &[bool]) -> bool {
        self.slots[column].is_none_or(|i| results[i])
    }
    pub(super) fn predicates(&self) -> &[Predicate] {
        &self.predicates
    }

    pub(super) fn row(&self, row: &impl Row) -> Result<Vec<bool>, String> {
        self.expressions
            .iter()
            .map(|expr| matches_row(row, expr))
            .collect()
    }

    pub(super) fn bound(
        &mut self,
        definition: &Arc<SeedDefinition>,
        context: &Context,
    ) -> Result<&[Expression], String> {
        if self.is_empty() {
            return Ok(&[]);
        }
        if self
            .bound
            .as_ref()
            .is_none_or(|(d, _)| !Arc::ptr_eq(d, definition))
        {
            let expressions = self
                .predicates
                .iter()
                .map(|p| {
                    let predicate = definition.prepare(p, context)?;
                    Expression::bound(&predicate, definition)
                })
                .collect::<Result<_, crate::Error>>()
                .map_err(|e| e.to_string())?;
            self.bound = Some((definition.clone(), expressions));
        }
        Ok(&self.bound.as_ref().unwrap().1)
    }

    pub(super) fn event(
        &mut self,
        row: &SeedView<'_>,
        context: &Context,
        results: &mut Vec<bool>,
    ) -> Result<(), String> {
        results.clear();
        for expr in self.bound(row.definition(), context)? {
            results.push(row.matches_expression(expr).map_err(|e| e.to_string())?);
        }
        Ok(())
    }
}

// The SQL compiler guards both arms of a comparison for three-valued logic.
// FILTER consumes only TRUE: comparing an absent or null operand cannot add
// a row. Strip this redundant read only at the root, never underneath NOT.
fn true_rows(mut predicate: Predicate) -> Predicate {
    if let Predicate::And(parts) = &mut predicate
        && let [Predicate::And(guard), Predicate::Compare {field, value, ..}] = parts.as_slice()
        && matches!(value, ciborium::Value::Integer(_) | ciborium::Value::Float(_))
        && let [Predicate::IsPresent(present), Predicate::Not(excluded)] = guard.as_slice()
        && present == field
        && matches!(excluded.as_ref(), Predicate::IsNull(null) if null == field)
    {
        return parts.pop().unwrap();
    }
    predicate
}

fn collect_fields(expr: &Json, out: &mut BTreeSet<String>) {
    if let Some(field) = expr["filter"]["field"].as_str() {
        out.insert(field.to_owned());
    }
    if expr["filter"]["value"]["kind"] == "field"
        && let Some(field) = expr["filter"]["value"]["value"].as_str() { out.insert(field.to_owned()); }
    for key in ["left", "right", "value"] {
        if let Some(child) = expr.get(key) {
            collect_fields(child, out);
        }
    }
}
