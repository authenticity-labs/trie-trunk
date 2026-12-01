//! Summary-backed relational execution. Only plans, coverage and final results
//! cross the host boundary; aggregate rows remain inside Rust.
use super::{SummaryPlan, SummaryReader, SummaryWindow};
use crate::relational::aggregate::{Contribution, Period, scalar};
use crate::{
    Error, error,
    relational::{Num, Reducer, Row},
};
use ciborium::Value as Data;
use serde::Deserialize;
use serde_json::Value as Json;
#[cfg(test)]
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Deserialize)]
pub struct Coverage {
    pub source: String,
    pub definition: String,
    pub time: u64,
    pub count: u64,
}
#[derive(Deserialize)]
pub struct CoverageGap {
    pub source: String,
    pub definition: String,
    pub from: u64,
    pub to: u64,
}
pub struct SummaryTable {
    reducer: Option<Reducer>,
    fields: Option<Vec<String>>,
    summary_source: bool,
    totals: bool,
    predicate: crate::Predicate,
    context: crate::cast::Context,
    scan: BTreeMap<(String, String), Vec<(u64, u64)>>,
    // WHERE population of only the periods handed back to the event cursor.
    // A gap, clipped period or unproved WHERE discards this proof for the scan.
    residual_count: Option<u64>,
    residual_filter: Option<crate::Predicate>,
    scanning: bool,
    expected: BTreeMap<(String, String, u64), (u64, bool)>,
    window: SummaryWindow,
    failed: bool,
}
impl SummaryTable {
    pub fn new(plan: &Json, coverage: Vec<Coverage>, from: u64, to: u64) -> Result<Self, Error> {
        let mut expected = BTreeMap::new();
        for row in coverage {
            if expected
                .insert((row.source, row.definition, row.time), (row.count, false))
                .is_some()
            {
                return Err(error("duplicate summary coverage hour"));
            }
        }
        let fields = if plan["relational"]["selection"]
            .as_array()
            .is_some_and(Vec::is_empty)
        {
            None
        } else {
            let mut fields = BTreeSet::new();
            fn visit(v: &Json, out: &mut BTreeSet<String>) {
                match v {
                    Json::Object(map) => {
                        if let Some(name) = map.get("field").and_then(Json::as_str) {
                            out.insert(name.to_owned());
                        }
                        for v in map.values() {
                            visit(v, out);
                        }
                    }
                    Json::Array(a) => {
                        for v in a {
                            visit(v, out)
                        }
                    }
                    _ => {}
                }
            }
            for (key, value) in plan.as_object().ok_or_else(||error("Invalid summary plan"))? {
                if key != "result" { visit(value, &mut fields); }
            }
            for name in plan["relational"]["groupBy"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Json::as_str)
            {
                fields.insert(name.to_owned());
            }
            Some(
                fields
                    .into_iter()
                    .filter(|n| n != "bucket" && n != "count")
                    .collect(),
            )
        };
        let totals = plan["source"] != "summaries" && plan["relational"]["groupBy"].is_array();
        let predicate = if totals {
            let fields: Vec<String> = match plan.get("search") {
                Some(search) => serde_json::from_value(search["fields"].clone())
                    .map_err(|_| error("Text search requires the selected text fields"))?,
                None => Vec::new(),
            };
            crate::request::plan_predicate(plan, &fields)?
                .as_ref().map(crate::request::predicate).transpose()?.unwrap_or(crate::Predicate::All)
        } else {
            crate::Predicate::All
        };
        let reducer = Reducer::new(plan).map_err(error)?;
        let residual_count = reducer.residual_filter().map(|_| 0);
        Ok(Self {
            totals,
            predicate,
            context: Default::default(),
            scan: BTreeMap::new(),
            residual_count,
            residual_filter: None,
            scanning: false,
            reducer: Some(reducer),
            fields,
            summary_source: plan["source"] == "summaries",
            expected,
            window: SummaryWindow::new(from..to)?,
            failed: false,
        })
    }
    /// A replica may know only part of the timeline. Never aggregate a summary
    /// hour whose count could overlap a subsequent event scan.
    pub fn with_gaps(mut self, gaps: Vec<CoverageGap>) -> Result<Self, Error> {
        let window = self.window.requested();
        for gap in gaps {
            if gap.from >= gap.to {
                return Err(error("invalid timeline coverage gap"));
            }
            let from = gap.from.max(window.start);
            let to = gap.to.min(window.end);
            if from >= to {
                continue;
            }
            self.residual_count = None;
            let key = (gap.source, gap.definition);
            let spans = self.scan.entry(key.clone()).or_default();
            spans.push((from, to));
            let first = from - from % crate::TIME_HOUR_MS;
            let keys: Vec<_> = self.expected.range(
                (key.0.clone(), key.1.clone(), first)..(key.0.clone(), key.1.clone(), to)
            ).map(|(hour, _)| hour.clone()).collect();
            for hour in keys {
                self.expected.remove(&hour);
                spans.push((hour.2.max(window.start), hour.2.saturating_add(crate::TIME_HOUR_MS).min(window.end)));
            }
        }
        Ok(self)
    }
    pub fn context(mut self, context: crate::cast::Context) -> Self {
        self.context = context.clone();
        self.reducer = self.reducer.take().map(|r| r.context(context));
        self
    }
    pub fn memory_budget(mut self, budget: crate::MemoryBudget) -> Self {
        self.reducer = self.reducer.take().map(|r| r.memory_budget(budget));
        self
    }
    pub fn read(
        &mut self,
        reader: &mut SummaryReader,
        source: &str,
        definition: &str,
    ) -> Result<(), Error> {
        if self.failed || self.scanning || self.reducer.is_none() {
            return Err(error("summary query is no longer writable"));
        }
        self.failed = true;
        let key = (source.to_owned(), definition.to_owned());
        let mut selected = BTreeSet::new();
        reader.prepare_day_activity()?;
        let mut hour_key = (key.0.clone(), key.1.clone(), 0);
        for (time, count) in reader.hour_counts()? {
            hour_key.2 = time;
            let Some((expected, seen)) =
                self.expected.get_mut(&hour_key)
            else {
                continue;
            };
            if *seen {
                return Err(error("Duplicate summary hour"));
            }
            if *expected != count {
                if self.totals {
                    continue;
                }
                return Err(error(
                    "Summary aggregates do not cover the selected timeline",
                ));
            }
            *seen = true;
            selected.insert(time);
        }
        let extent = if self.totals { reader.event_extent()? } else { reader.extent()? };
        let covered = self.window.covered();
        let from = extent.start.max(covered.start);
        let to = extent.end.min(covered.end);
        if from < to && !selected.is_empty() {
            let reducer = self.reducer.as_mut().unwrap();
            let summary = self.summary_source;
            let predicate = (self.totals && !matches!(self.predicate, crate::Predicate::All)).then_some(&self.predicate);
            let filters = if self.totals { reducer.filter_predicates().to_vec() } else { Vec::new() };
            let window = self.window.requested();
            let count_only = self.totals && reducer.counts_rows_only();
            let count_column_only = reducer.uses_only_period_counts();
            let mut periods = 0usize;
            let mut event_sum = 0u128;
            let mut proved_count = 0u64;
            let mut filter_counts = Vec::with_capacity(filters.len());
            reader.views(
                &SummaryWindow::new(from..to)?,
                self.totals,
                |plan| BoundPeriod::new(plan, self.fields.as_deref(), predicate, &filters, &self.context),
                |bound, sealed, time, count, row| {
                    if !selected.contains(&(time - time % crate::TIME_HOUR_MS)) {
                        return Ok(());
                    }
                    if count_column_only {
                        periods += 1;
                        event_sum += u128::from(count);
                        return Ok(());
                    }
                    let plan = bound.plan;
                    if !self.totals {
                        reducer.bind(plan.source()).map_err(error)?;
                    }
                    let view = View {
                        plan,
                        row,
                        time,
                        count,
                        summary,
                        names: &bound.names,
                    };
                    if !self.totals {
                        return reducer.push_row(&view).map_err(error);
                    }
                    if count == 0 {
                        return Ok(());
                    }
                    let end = time + super::SUMMARY_PERIOD_MS;
                    let exact = match &bound.predicate {
                        None => Some(count),
                        Some(proof) if sealed => proof.exact(&view)?,
                        Some(_) => None,
                    };
                    if exact == Some(0) {
                        return Ok(());
                    }
                    let whole_period = time >= window.start && end <= window.end;
                    if whole_period {
                        if let Some(n) = exact {
                            if count_only {
                                proved_count = proved_count.checked_add(n).ok_or(Error::Overflow)?;
                                return Ok(());
                            }
                            filter_counts.clear();
                            for filter in &bound.filters {
                                filter_counts.push(if sealed { filter.exact(&view)? } else { None });
                            }
                            if reducer.period_total(&view, n, &filter_counts).map_err(error)? {
                                return Ok(());
                            }
                        }
                    }
                    self.residual_count = match (self.residual_count, exact) {
                        (Some(total), Some(n)) if whole_period => Some(total.checked_add(n).ok_or(Error::Overflow)?),
                        _ => None,
                    };
                    self.scan
                        .entry(key.clone())
                        .or_default()
                        .push((time.max(window.start), end.min(window.end)));
                    Ok(())
                },
            )?;
            if periods > 0 {
                reducer.merge_period_counts(periods, event_sum).map_err(error)?;
            }
            if proved_count > 0 { reducer.add_row_count(proved_count).map_err(error)?; }
        }
        self.failed = false;
        Ok(())
    }
    /// The time index proves COUNT(*) when every contributing hour is wholly
    /// inside the requested window. A sparse timeline must first supply its gaps.
    pub fn apply_hour_counts(&mut self) -> Result<bool, Error> {
        let window = self.window.requested();
        if !self.totals || self.failed || self.scanning || !self.scan.is_empty()
            || !matches!(self.predicate, crate::Predicate::All)
        {
            return Ok(false);
        }
        let Some(reducer) = self.reducer.as_mut().filter(|r| r.counts_rows_only()) else {
            return Ok(false);
        };
        let mut total = 0u64;
        for ((_, _, hour), &(count, seen)) in &self.expected {
            if seen || (count > 0 && (*hour < window.start
                || hour.checked_add(crate::TIME_HOUR_MS).is_none_or(|end| end > window.end)))
            {
                return Ok(false);
            }
            total = total.checked_add(count).ok_or(Error::Overflow)?;
        }
        reducer.add_row_count(total).map_err(error)?;
        self.scanning = true;
        Ok(true)
    }

    /// Freeze summary coverage before opening event cursors. Each range belongs
    /// to one registered storage generation and uses half-open event time.
    pub fn remaining(&mut self) -> Result<Vec<(String, String, Vec<(u64, u64)>)>, Error> {
        if self.failed || self.scanning || !self.totals {
            return Err(error("invalid aggregate scan transition"));
        }
        if self.apply_hour_counts()? {
            return Ok(Vec::new());
        }
        self.scanning = true;
        let window = self.window.requested();
        for ((source, definition, hour), (count, seen)) in &self.expected {
            if !seen && *count != 0 {
                let from = (*hour).max(window.start);
                let to = hour.saturating_add(crate::TIME_HOUR_MS).min(window.end);
                if from < to {
                    self.residual_count = None;
                    self.scan
                        .entry((source.clone(), definition.clone()))
                        .or_default()
                        .push((from, to));
                }
            }
        }
        let mut output = Vec::new();
        for ((source, definition), mut spans) in std::mem::take(&mut self.scan) {
            spans.sort_unstable();
            let mut ranges = Vec::<(u64, u64)>::new();
            for (a, b) in spans {
                if let Some(last) = ranges.last_mut().filter(|last| last.1 >= a) {
                    last.1 = last.1.max(b);
                } else {
                    ranges.push((a, b));
                }
            }
            output.push((source, definition, ranges));
        }
        if !output.is_empty() && let Some(count) = self.residual_count {
            let reducer = self.reducer.as_mut().unwrap();
            self.failed = true;
            reducer.add_row_count(count).map_err(error)?;
            self.residual_filter = reducer.residual_filter().cloned();
            self.failed = false;
        }
        Ok(output)
    }
    pub fn event_query(&self) -> crate::Query {
        let predicate = match (&self.predicate, &self.residual_filter) {
            (_, None) => self.predicate.clone(),
            (crate::Predicate::All, Some(filter)) => filter.clone(),
            (outer, Some(filter)) => crate::Predicate::And(vec![outer.clone(), filter.clone()]),
        };
        crate::Query::new()
            .filter(predicate)
            .context(self.context.clone())
            .select(
                self.reducer
                    .as_ref()
                    .into_iter()
                    .flat_map(|r| r.selected_fields())
                    .collect::<BTreeSet<_>>(),
            )
    }
    pub fn events(&mut self, batch: &crate::Batch) -> Result<(), Error> {
        if !self.scanning || self.failed {
            return Err(error("aggregate scan is not active"));
        }
        self.failed = true;
        self.reducer
            .as_mut()
            .ok_or_else(|| error("aggregate finished"))?
            .events(batch, self.residual_filter.is_some())
            .map_err(error)?;
        self.failed = false;
        Ok(())
    }
    pub fn finish(&mut self) -> Result<Json, Error> {
        if self.failed {
            return Err(error("summary query failed"));
        }
        if !self.scanning
            && (!self.scan.is_empty()
                || self
                    .expected
                    .values()
                    .any(|(count, seen)| *count > 0 && !*seen))
        {
            return Err(error(
                "Summary aggregates do not cover the selected timeline",
            ));
        }
        self.reducer
            .take()
            .ok_or_else(|| error("summary query already finished"))?
            .finish()
            .map_err(error)
    }
}

#[derive(Clone)]
enum Lookup {
    Field(usize),
    Member(usize, String),
    Missing,
}
impl Lookup {
    fn new(plan: &SummaryPlan, name: &str) -> Self {
        if let Some((base, member)) = name.rsplit_once('.') {
            if let Some(index) = plan.field_index(base) {
                return Self::Member(index, member.into());
            }
        }
        plan.field_index(name)
            .map(Self::Field)
            .unwrap_or(Self::Missing)
    }
}
struct View<'a, 'b> {
    plan: &'a SummaryPlan,
    row: &'a pil_codec::api::PillView<'b>,
    time: u64,
    count: u64,
    summary: bool,
    names: &'a BTreeMap<String, Lookup>,
}
/// Bound to the actual row Definition and (for mixed days) its exception bitmap.
pub(super) struct BoundPeriod<'p> {
    plan: &'p SummaryPlan,
    names: BTreeMap<String, Lookup>,
    predicate: Option<PeriodPredicate<'p>>,
    filters: Vec<PeriodPredicate<'p>>,
}
impl<'p> BoundPeriod<'p> {
    fn new(plan: &'p SummaryPlan, fields: Option<&[String]>, predicate: Option<&crate::Predicate>,
        filters: &[crate::Predicate], context: &crate::cast::Context) -> Result<Self, Error> {
        let bind = |p: &crate::Predicate| PeriodPredicate::bind(plan, p, context);
        Ok(Self {
            plan,
            names: fields.into_iter().flatten().map(|f| (f.clone(), Lookup::new(plan, f))).collect(),
            predicate: predicate.map(bind).transpose()?,
            filters: filters.iter().map(bind).collect::<Result<_, _>>()?,
        })
    }
}
enum PeriodPredicate<'p> {
    Valued(usize),
    Preview(super::SummaryPreview<'p>),
}
impl<'p> PeriodPredicate<'p> {
    fn bind(plan: &'p SummaryPlan, predicate: &crate::Predicate, context: &crate::cast::Context) -> Result<Self, Error> {
        if let crate::Predicate::And(parts) = predicate
            && let [crate::Predicate::IsPresent(field), crate::Predicate::Not(inner)] = parts.as_slice()
            && matches!(inner.as_ref(), crate::Predicate::IsNull(other) if other == field)
            && let Some(i) = plan.field_index(field)
        {
            return Ok(Self::Valued(i));
        }
        Ok(Self::Preview(plan.preview_with(predicate, context)?))
    }
    fn exact(&self, view: &View<'_, '_>) -> Result<Option<u64>, Error> {
        match self {
            Self::Valued(i) if view.plan.is_null(view.row, *i)? => Ok(None),
            Self::Valued(i) => Ok(Some(view.counts(*i).map_err(error)?.0)),
            Self::Preview(proof) => {
                let bounds = proof.count_with_total(view.row, view.count)?;
                Ok((bounds.upper == 0 || proof.complete() && bounds.is_exact()).then_some(bounds.upper))
            }
        }
    }
}
impl View<'_, '_> {
    fn lookup(&self, name: &str) -> Lookup {
        self.names
            .get(name)
            .cloned()
            .unwrap_or_else(|| Lookup::new(self.plan, name))
    }
    fn counts(&self, index: usize) -> Result<(u64, u64), String> {
        let (count, nulls) = self
            .plan
            .counts(self.row, index)
            .map_err(|e| e.to_string())?;
        if count.checked_add(nulls).is_none_or(|n| n > self.count) {
            return Err("summary field counts exceed event count".into());
        }
        Ok((count, nulls))
    }
    fn member(&self, index: usize, name: &str) -> Result<Option<Json>, String> {
        if let Some(n) = self
            .plan
            .number_member(self.row, index, name)
            .map_err(|e| e.to_string())?
        {
            return Ok(Some(n.map(Num::json).unwrap_or(Json::Null)));
        }
        let value = self
            .plan
            .project_field(self.row, index)
            .map_err(|e| e.to_string())?;
        if let Data::Map(fields) = value {
            fields
                .into_iter()
                .find(|(k, _)| k.as_text() == Some(name))
                .map(|(_, v)| scalar(v).map_err(|e| e.to_string()))
                .transpose()
        } else {
            Ok(Some(Json::Null))
        }
    }
    fn measure(&self, index: usize, name: &str) -> Result<Option<Num>, String> {
        if let Some(value) = self
            .plan
            .number_member(self.row, index, name)
            .map_err(|e| e.to_string())?
        {
            return Ok(value);
        }
        self.member(index, name)?
            .filter(|v| !v.is_null())
            .as_ref()
            .map(Num::read)
            .transpose()
    }
}
impl Row for View<'_, '_> {
    fn count(&self) -> Result<u64, String> {
        Ok(self.count)
    }
    fn values(&self) -> Result<Json, String> {
        let mut values = serde_json::Map::new();
        values.insert("bucket".into(), self.time.into());
        values.insert("count".into(), Num::Uint(self.count.into()).json());
        for (name, value) in self.plan.object(self.row).map_err(|e| e.to_string())? {
            match scalar(value).map_err(|e| e.to_string())? {
                Json::Object(fields) => {
                    for (member, value) in fields {
                        values.insert(format!("{name}.{member}"), value);
                    }
                }
                Json::Null => {
                    values.insert(name, Json::Null);
                }
                _ => return Err("summary class must be an object".into()),
            }
        }
        Ok(Json::Object(values))
    }
    fn scalar(&self, name: &str) -> Result<Option<Json>, String> {
        if self.summary {
            match name {
                "bucket" => return Ok(Some(self.time.into())),
                "count" => return Ok(Some(Num::Uint(self.count.into()).json())),
                _ => {}
            }
        }
        if self.summary {
            match self.lookup(name) {
                Lookup::Member(index, member) => {
                    return self
                        .member(index, &member)?
                        .map(Some)
                        .ok_or_else(|| format!("Summary does not retain field {name}"));
                }
                Lookup::Field(index)
                    if self
                        .plan
                        .is_null(self.row, index)
                        .map_err(|e| e.to_string())? =>
                {
                    return Ok(Some(Json::Null));
                }
                _ => {}
            }
        }
        self.key(name)?
            .ok_or_else(|| format!("Summary cannot separate values of {name} within a bucket"))
    }
    fn number(&self, name: &str) -> Result<Option<Num>, String> {
        if self.summary {
            match name {
                "bucket" => return Ok(Some(Num::Uint(self.time.into()))),
                "count" => return Ok(Some(Num::Uint(self.count.into()))),
                _ => {}
            }
            if let Lookup::Member(index, member) = self.lookup(name) {
                if let Some(value) = self
                    .plan
                    .number_member(self.row, index, &member)
                    .map_err(|e| e.to_string())?
                {
                    return Ok(value);
                }
            }
        }
        self.scalar(name)?
            .filter(|v| !v.is_null())
            .as_ref()
            .map(Num::read)
            .transpose()
    }
    fn aggregate(
        &self,
        name: &str,
        op: &str,
    ) -> Result<(u64, Option<Num>, Option<Num>, Option<Num>), String> {
        self.contribution(name, op)?
            .ok_or_else(|| format!("Summary has no {op} aggregate for {name}"))
    }
}

impl Period for View<'_, '_> {
    fn distinct_values(&self, field: &str, matched: u64) -> Result<Option<Vec<Json>>, String> {
        let Some(index) = self.plan.field_index(field) else { return Ok(None) };
        if self.plan.is_null(self.row, index).map_err(|e| e.to_string())? { return Ok(None); }
        let (valued, _) = self.counts(index)?;
        if valued == 0 || matched == 0 { return Ok(Some(Vec::new())); }
        if matched == self.count && let Some(bins) = self.histogram(field)? {
            return Ok(Some(bins.into_iter().filter(|(_, n)| *n > 0)
                .filter_map(|(value, _)| value.filter(|v| !v.is_null())).collect()));
        }
        self.plan.distinct_numbers(self.row, index, matched, self.count - valued)
            .map_err(|e| e.to_string())?
            .map(|values| values.into_iter().map(scalar).collect::<Result<_, _>>())
            .transpose().map_err(|e| e.to_string())
    }

    fn histogram(&self, name: &str) -> Result<Option<Vec<(Option<Json>, u64)>>, String> {
        let Some(index) = self.plan.field_index(name) else { return Ok(None) };
        let Some(bins) = self.plan.histogram(self.row, index).map_err(|e| e.to_string())? else { return Ok(None) };
        let (valued, nulls) = self.counts(index)?;
        let mut groups = Vec::with_capacity(bins.len());
        let mut total = 0u64;
        for (value, count) in bins {
            total = total.checked_add(count).ok_or("category count overflow")?;
            groups.push((Some(scalar(value).map_err(|e| e.to_string())?), count));
        }
        if total != valued { return Err("category counts differ from field population".into()); }
        if nulls > 0 { groups.push((Some(Json::Null), nulls)); }
        let absent = self.count - valued - nulls;
        if absent > 0 { groups.push((None, absent)); }
        Ok(Some(groups))
    }

    fn key(&self, name: &str) -> Result<Option<Option<Json>>, String> {
        let Some(index) = self.plan.field_index(name) else {
            return Ok(None);
        };
        if self
            .plan
            .is_null(self.row, index)
            .map_err(|e| e.to_string())?
        {
            return Ok(None);
        }
        let (count, nulls) = self.counts(index)?;
        if count == 0 {
            return Ok(if nulls == self.count {
                Some(Some(Json::Null))
            } else if nulls == 0 {
                Some(None)
            } else {
                None
            });
        }
        if count == self.count {
            let min = self.member(index, "min")?;
            if min.is_some() && min == self.member(index, "max")? {
                return Ok(Some(min));
            }
        }
        Ok(None)
    }

    fn contribution(&self, name: &str, op: &str) -> Result<Option<Contribution>, String> {
        let Some(index) = self.plan.field_index(name) else {
            return Ok(None);
        };
        if matches!(op, "bool_and" | "bool_or") {
            let counts = self.plan.boolean_counts(self.row, index).map_err(|e| e.to_string())?;
            return Ok(counts.map(|(n, trues)| (n, None, None, Some(Num::Uint(trues.into())))));
        }
        if self
            .plan
            .is_null(self.row, index)
            .map_err(|e| e.to_string())?
        {
            return Ok(None);
        }
        let (count, _) = self.counts(index)?;
        let mut part = (count, None, None, None);
        if count > 0 && op != "count" {
            let (member, slot) = match op {
                "min" => ("min", &mut part.1),
                "max" => ("max", &mut part.2),
                "avg" | "sum" => ("sum", &mut part.3),
                _ => return Err(format!("Unsupported aggregate {op}")),
            };
            let Some(n) = self.measure(index, member)? else {
                return Ok(None);
            };
            *slot = Some(n);
        }
        Ok(Some(part))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hour_counts_prove_only_complete_unfiltered_row_counts() {
        let hour = crate::TIME_HOUR_MS;
        let plan = json!({"source":"events","relational":{"selection":[{"function":"count","alias":"n"}],"groupBy":[]}});
        let table = |plan: &Json, from, to| {
            let coverage = [("a", 0, 3), ("b", 0, 5), ("a", hour, 7)].map(|(source, time, count)| Coverage {
                source: source.into(), definition: "rx".into(), time, count,
            });
            SummaryTable::new(plan, coverage.into(), from, to).unwrap()
        };
        let mut complete = table(&plan, 0, 2 * hour);
        assert!(complete.remaining().unwrap().is_empty());
        assert_eq!(complete.finish().unwrap()["rows"], json!([[{"$integer":"15"}]]));
        assert!(!table(&plan, 1, 2 * hour).apply_hour_counts().unwrap());
        assert!(!table(&plan, 0, 2 * hour - 1).apply_hour_counts().unwrap());
        let gap = CoverageGap { source: "a".into(), definition: "rx".into(), from: 0, to: hour };
        assert!(!table(&plan, 0, 2 * hour).with_gaps(vec![gap]).unwrap().apply_hour_counts().unwrap());
        let mut grouped = plan.clone();
        grouped["relational"]["groupBy"] = json!(["site"]);
        assert!(!table(&grouped, 0, 2 * hour).apply_hour_counts().unwrap());
        let mut field_count = plan.clone();
        field_count["relational"]["selection"][0]["field"] = "site".into();
        assert!(!table(&field_count, 0, 2 * hour).apply_hour_counts().unwrap());
        let mut filtered = plan;
        filtered["predicate"] = json!({"kind":"filter","filter":{"field":"size","op":">","value":{"kind":"number","value":"0"}}});
        assert!(!table(&filtered, 0, 2 * hour).apply_hour_counts().unwrap());
    }
    use crate::{Field, SeedDefinition, doc, summaries::*};

    // Retained only as an independent oracle for the prior object adapter.
    fn materialized(time: u64, count: u64, fields: crate::Object, summary: bool) -> Json {
        let mut values = serde_json::Map::new();
        let mut measures = serde_json::Map::new();
        if summary {
            values.insert("bucket".into(), time.into());
            values.insert("count".into(), json!({"$integer":count.to_string()}));
        }
        for (name, field) in fields {
            if field == Data::Null {
                if summary {
                    values.insert(name, Json::Null);
                }
                continue;
            }
            let Json::Object(fields) = scalar(field).unwrap() else {
                panic!()
            };
            let mut measure = serde_json::Map::new();
            for (key, value) in fields {
                if summary {
                    values.insert(format!("{name}.{key}"), value.clone());
                }
                let value = if key == "count" || key == "null_count" {
                    value.get("$integer").cloned().unwrap_or(value)
                } else {
                    value
                };
                measure.insert(
                    if key == "null_count" {
                        "nulls".into()
                    } else {
                        key
                    },
                    value,
                );
            }
            measures.insert(name, Json::Object(measure));
        }
        json!({"count":count,"values":values,"measures":measures})
    }
    #[test]
    fn typed_members_match_object_reduction_across_classes_and_widths() {
        let document = doc::new("reduction")
            .field(
                Field::new("wide")
                    .r#type("uint")
                    .size(16)
                    .annotation("#summ(numeric)"),
            )
            .field(
                Field::new("signed")
                    .r#type("int")
                    .size(16)
                    .annotation("#summ(numeric)"),
            )
            .field(
                Field::new("float")
                    .r#type("float")
                    .size(8)
                    .annotation("#summ(numeric)"),
            )
            .field(
                Field::new("time")
                    .r#type("uint")
                    .size(6)
                    .annotation("#summ(temporal)"),
            )
            .field(
                Field::new("flag")
                    .r#type("bool")
                    .annotation("#summ(boolean)"),
            )
            .field(
                Field::new("status")
                    .closed_enum("uint", [200u32, 404, 500].map(Into::into))
                    .annotation("#summ(categorical)"),
            )
            .field(
                Field::new("duration.max")
                    .r#type("uint")
                    .size(3)
                    .annotation("#summ(numeric)"),
            )
            .sign()
            .unwrap();
        let source = SeedDefinition::prescribe(&document).unwrap();
        let plan = source.summaries(288).unwrap();
        let mut day = plan.accumulator(0).unwrap();
        for i in 0..8u32 {
            day.ingest((7 + u64::from(i) * 29) * 300_000, i, |n, s| {
                s.set_uint("wide", (1u128 << 100) + n as u128)?;
                s.set_int("signed", -(1i128 << 100) + n as i128)?;
                if n % 3 == 0 {
                    s.set_null("float")?;
                } else if n % 3 == 1 {
                    s.set_float("float", n as f64 + 0.25)?;
                }
                s.set_uint("time", 1000 + n)?;
                s.set_bool("flag", n % 2 == 0)?;
                s.set_enum("status", [200u32, 404, 500][n as usize % 3].into())?;
                s.set_uint("duration.max", n)?;
                Ok(())
            })
            .unwrap();
        }
        day.complete(day.end()).unwrap();
        let bytes = day.seal().unwrap().bytes().to_vec();
        let mut reader = SummaryReader::pack(plan.layout().clone(), bytes, 0).unwrap();
        let full_counts = reader.hour_counts().unwrap();
        reader.prepare_day_activity().unwrap();
        assert_eq!(reader.hour_counts().unwrap(), full_counts);
        assert_eq!(reader.event_extent().unwrap(), 7 * 300_000..211 * 300_000);
        let projections = [
            "bucket",
            "count",
            "wide.min",
            "wide.max",
            "wide.sum",
            "wide.mean",
            "signed.sum",
            "float.sum",
            "float.mean",
            "float.count",
            "float.null_count",
            "float.absent_count",
            "time.earliest",
            "time.latest",
            "flag.true_count",
            "flag.false_count",
            "flag.true_proportion",
            "status.values",
            "status.distinct",
            "duration.max.sum",
        ];
        let cases = [
            json!({"source":"summaries","relational":{"selection":[]}}),
            json!({"source":"summaries","relational":{"selection":projections.iter().map(|f|json!({"field":f,"alias":f})).collect::<Vec<_>>()}}),
            json!({"source":"summaries","relational":{"selection":[{"field":"wide.sum","function":"sum","alias":"sum"},{"field":"signed.min","function":"min","alias":"min"},{"field":"flag.true_count","function":"sum","alias":"true"}],"groupBy":[]}}),
            json!({"source":"events","relational":{"selection":[{"function":"count","alias":"count"},{"field":"wide","function":"sum","alias":"wide"},{"field":"float","function":"avg","alias":"float"}],"groupBy":[]}}),
            json!({"source":"summaries","predicate":{"kind":"filter","filter":{"field":"float.count","op":">","value":{"kind":"number","value":"0"}}},"relational":{"selection":[{"field":"float.mean","alias":"mean"}]}}),
        ];
        for query in cases {
            let summary = query["source"] == "summaries";
            let mut reference = Reducer::new(&query).unwrap();
            reader
                .rows(
                    &SummaryWindow::new(0..86_400_000).unwrap(),
                    |time, count, fields| {
                        reference
                            .push(&materialized(time, count, fields, summary))
                            .map_err(error)
                    },
                )
                .unwrap();
            let coverage = reader
                .hour_counts()
                .unwrap()
                .into_iter()
                .map(|(time, count)| Coverage {
                    source: "test".into(),
                    definition: "rx".into(),
                    time,
                    count,
                })
                .collect();
            let mut table = SummaryTable::new(&query, coverage, 0, 86_400_000).unwrap();
            table.read(&mut reader, "test", "rx").unwrap();
            assert_eq!(
                table.finish().unwrap(),
                reference.finish().unwrap(),
                "{query}"
            );
        }
    }
}
