//! Reduce an exact event selection using compatible period aggregates and filtered Seed views.
use super::*;
use crate::Cell;
use ciborium::Value as Data;
pub(crate) use super::dataset::scalar;
pub(crate) type Contribution = (u64, Option<Num>, Option<Num>, Option<Num>);

/// A missing proof requests event evaluation. Read errors still fail the query.
pub(crate) trait Period: Row {
    fn distinct_values(&self, field: &str, matched: u64) -> Result<Option<Vec<Json>>, String>;
    fn histogram(&self, field: &str) -> Result<Option<Vec<(Option<Json>, u64)>>, String>;
    fn key(&self, field: &str) -> Result<Option<Option<Json>>, String>;
    fn contribution(&self, field: &str, op: &str) -> Result<Option<Contribution>, String>;
}

impl Reducer {
    pub(crate) fn counts_rows_only(&self) -> bool {
        self.filters.is_empty() && self.spec.group_by.as_deref() == Some(&[][..])
            && !self.spec.selection.is_empty()
            && self.spec.selection.iter().all(|s| s.function.map(Aggregate::name) == Some("count") && s.field.is_none())
    }

    /// The fixed count column exists in every summary row, including empty periods.
    pub(crate) fn uses_only_period_counts(&self) -> bool {
        self.plan["source"] == "summaries"
            && self.plan.get("predicate").is_none()
            && self.plan.get("search").is_none()
            && self.plan["filters"].as_array().is_none_or(Vec::is_empty)
            && self.filters.is_empty()
            && self.spec.group_by.as_deref() == Some(&[])
            && !self.spec.selection.is_empty()
            && self.spec.selection.iter().all(|s| matches!(
                (s.function, s.field.as_deref()),
                (Some(Aggregate::Count), None | Some("count")) | (Some(Aggregate::Sum), Some("count"))
            ))
    }

    pub(crate) fn merge_period_counts(&mut self, periods: usize, events: u128) -> Result<(), String> {
        self.admit_rows(periods)?;
        let group = accumulators(&mut self.groups, &mut self.memory, self.spec.selection.len(), vec![])?;
        for (acc, selection) in group.iter_mut().zip(&self.spec.selection) {
            let sum = (selection.function == Some(Aggregate::Sum)).then_some(Num::Uint(events));
            acc.merge(periods as u64, None, None, sum)?;
        }
        Ok(())
    }

    pub(crate) fn add_row_count(&mut self, count: u64) -> Result<(), String> {
        let group = accumulators(&mut self.groups, &mut self.memory, self.spec.selection.len(), vec![])?;
        for (i, acc) in group.iter_mut().enumerate() {
            if self.filters.slot(i).is_none() {
                debug_assert!(self.spec.selection[i].function == Some(Aggregate::Count) && self.spec.selection[i].field.is_none());
                acc.merge(count, None, None, None)?;
            }
        }
        Ok(())
    }

    /// Once the input population is known, only the shared FILTER can change
    /// the other accumulators. Grouped queries must retain nonmatching groups.
    pub(crate) fn residual_filter(&self) -> Option<&crate::Predicate> {
        let [predicate] = self.filters.predicates() else { return None };
        let eligible = self.spec.group_by.as_deref() == Some(&[][..])
            && self.spec.selection.iter().enumerate().all(|(i, s)|
                self.filters.slot(i).is_some() || (s.function == Some(Aggregate::Count) && s.field.is_none()));
        eligible.then_some(predicate)
    }

    pub fn selected_fields(&self) -> impl Iterator<Item = String> + '_ {
        self.spec
            .selection
            .iter()
            .filter_map(|s| s.field.clone())
            .chain(self.spec.group_by.iter().flatten().cloned())
            .chain(self.filters.fields())
    }
    pub(crate) fn filter_predicates(&self) -> &[crate::Predicate] { self.filters.predicates() }
    pub(crate) fn period_total(&mut self, row: &impl Period, matched: u64, filter_counts: &[Option<u64>]) -> Result<bool, String> {
        // Marginal counts are a complete proof only for one grouping dimension
        // and when every row in the period qualified.
        if let Some([field]) = self.spec.group_by.as_deref()
            && self.filters.is_empty()
            && self.spec.selection.iter().all(|s| matches!(s.function, None | Some(Aggregate::Count | Aggregate::BoolAnd | Aggregate::BoolOr))
                && s.field.as_ref().is_none_or(|f| f == field))
            && matched == row.count()?
            && let Some(bins) = row.histogram(field)?
        {
            for (key, count) in bins {
                let valued = key.as_ref().is_some_and(|v| !v.is_null());
                let boolean = key.as_ref().and_then(Json::as_bool);
                let acc = accumulators(&mut self.groups, &mut self.memory, self.spec.selection.len(), vec![key])?;
                for (slot, selection) in acc.iter_mut().zip(&self.spec.selection) {
                    if matches!(selection.function, Some(Aggregate::BoolAnd | Aggregate::BoolOr)) {
                        if valued {
                            let value = boolean.ok_or_else(|| format!("Boolean aggregate requires a boolean field {field}"))?;
                            let trues = if value { count } else { 0 };
                            slot.merge(count, None, None, Some(Num::Uint(trues.into())))?;
                        }
                    } else if selection.function.is_some() {
                        let n = if selection.field.is_none() || valued { count } else { 0 };
                        slot.merge(n, None, None, None)?;
                    }
                }
            }
            return Ok(true);
        }
        let mut keys = Vec::new();
        for field in self.spec.group_by.iter().flatten() {
            let Some(key) = row.key(field)? else {
                return Ok(false);
            };
            keys.push(key);
        }
        // Stage the complete projection before merging: a missing statistic sends the
        // entire period to the cursor, including columns that could be summarized.
        let mut contributions = Vec::with_capacity(self.spec.selection.len());
        let mut distinct_values=Vec::new();
        let population = row.count()?;
        for (index, s) in self.spec.selection.iter().enumerate() {
            let Some(op) = s.function.map(Aggregate::name) else {
                contributions.push(None);
                continue;
            };
            if self.accumulator_slots[index] != index {
                contributions.push(None);
                continue;
            }
            let matched = match self.filters.slot(index) {
                None => matched,
                Some(i) => match filter_counts[i] {
                    Some(0) => { contributions.push(None); continue; }
                    Some(n) if matched == population => n,
                    Some(n) if n == population => matched,
                    _ => return Ok(false),
                },
            };
            if let Some(function) = s.function.filter(|op| op.tracks_distinct()) {
                let field=s.field.as_deref().ok_or("Missing distinct field")?;
                let Some(values) = row.distinct_values(field, matched)? else { return Ok(false) };
                distinct_values.push((index, function, values));
                contributions.push(None);
                continue;
            }
            let part = if let Some(field) = &s.field {
                if matched != population {
                    if op == "count"
                        && let Some((valued, _, _, _)) = row.contribution(field, "count")?
                        && (valued == 0 || valued == population)
                    {
                        contributions.push(Some((matched.min(valued), None, None, None)));
                        continue;
                    }
                    return Ok(false);
                }
                let Some(value) = row.contribution(field, op)? else {
                    return Ok(false);
                };
                value
            } else {
                (matched, None, None, None)
            };
            contributions.push(Some(part));
        }
        let acc = accumulators(
            &mut self.groups,
            &mut self.memory,
            self.spec.selection.len(),
            keys,
        )?;
        for (index, function, values) in distinct_values {
            for value in values { acc[index].include(function, &value, &mut self.memory)?; }
        }
        for (acc, part) in acc.iter_mut().zip(contributions) {
            if let Some((count, min, max, sum)) = part {
                acc.merge(count, min, max, sum)?;
            }
        }
        Ok(true)
    }
    pub(crate) fn events(&mut self, batch: &crate::Batch, population_counted: bool) -> Result<(), String> {
        let groups = self
            .spec
            .group_by
            .as_deref()
            .ok_or("Missing aggregate keys")?;
        let size = self.spec.selection.len();
        if self.counts_rows_only() {
            return self.add_row_count(batch.len() as u64);
        }
        let mut reader = batch.reader();
        let mut matches = Vec::new();
        for i in 0..batch.len() {
            let view = reader.view(i).map_err(|e| e.to_string())?;
            self.filters.event(&view, &self.context, &mut matches)?;
            let get = |f: &str| view.get(f).map_err(|e| e.to_string());
            let mut keys = Vec::with_capacity(groups.len());
            for field in groups {
                keys.push(match get(field)? {
                    Cell::Absent => None,
                    Cell::Value(v) => Some(scalar(v).map_err(|e| e.to_string())?),
                });
            }
            let acc = accumulators(&mut self.groups, &mut self.memory, size, keys)?;
            for (i, (s, a)) in self.spec.selection.iter().zip(acc).enumerate() {
                if self.accumulator_slots[i] != i { continue; }
                if population_counted && self.filters.slot(i).is_none() { continue; }
                if !self.filters.accepts(i, &matches) { continue; }
                let Some(op) = s.function.map(Aggregate::name) else {
                    continue;
                };
                let Some(f) = &s.field else {
                    a.merge(1, None, None, None)?;
                    continue;
                };
                let Cell::Value(v) = get(f)? else { continue };
                if matches!(v, Data::Null) {
                    continue;
                }
                if matches!(s.function, Some(Aggregate::BoolAnd | Aggregate::BoolOr)) {
                    a.add_bool(v.as_bool().ok_or_else(|| format!("{op} requires a boolean field {f}"))?)?;
                    continue;
                }
                if op == "count_distinct" {
                    a.include(Aggregate::CountDistinct, &scalar(v).map_err(|e| e.to_string())?, &mut self.memory)?;
                    continue;
                }
                if op == "count" {
                    a.merge(1, None, None, None)?;
                    continue;
                }
                let n = match v {
                    Data::Integer(n) => Num::Int(n.into()),
                    Data::Float(n) if n.is_finite() => Num::Float(n),
                    Data::Tag(2, _) => {
                        Num::Uint(pil_codec::unsigned_native(&v).map_err(|e| e.to_string())?)
                    }
                    Data::Tag(3, _) => {
                        Num::Int(pil_codec::signed_native(&v).map_err(|e| e.to_string())?)
                    }
                    _ => return Err(format!("{op} requires finite numeric data for {f}")),
                };
                if let Some(function) = s.function.filter(|op| op.tracks_distinct()) {
                    a.include_number(function, n, &mut self.memory)?;
                    continue;
                }
                a.merge(
                    1,
                    (op == "min").then_some(n),
                    (op == "max").then_some(n),
                    matches!(op, "sum" | "avg").then_some(n),
                )?;
            }
        }
        Ok(())
    }
}
