//! Two-input hash equijoin. Both inputs are ordinary filtered Seed cursors.
use crate::{
    Cell, Cursor, Error, MemoryBudget, MemoryLease, Object, OwnedBatchReader, Predicate, Query,
    SeedDefinition, error,
};
mod input;
use crate::relational::dataset::value_bytes;
use ciborium::Value as Data;
#[cfg(feature = "registration")]
pub use input::ObjectInput;
pub use input::Rows;
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Side {
    Left,
    Right,
}
impl Side {
    pub fn index(self) -> usize {
        match self {
            Self::Left => 0,
            Self::Right => 1,
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Kind {
    Inner,
    Left,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct Input {
    pub path: Vec<String>,
    pub alias: String,
    pub filters: Vec<serde_json::Value>,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct Column {
    pub side: Side,
    pub field: String,
    pub name: String,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct Plan {
    pub inputs: [Input; 2],
    pub kind: Kind,
    pub keys: Vec<[String; 2]>,
    pub columns: Vec<Column>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dataset: Option<serde_json::Value>,
}


struct Slot {
    side: Side,
    index: usize,
    name: String,
}
fn check_domains(defs: [&[Arc<SeedDefinition>]; 2], columns: [(usize, &str); 2]) -> Result<(), Error> {
    let mut domain = None;
    for (side, name) in columns {
        let mut exists = false;
        for def in defs[side] {
            if let Some(ty) = crate::query::coercion::field_domain(def, name)? {
                if domain.as_ref().is_some_and(|expected| expected != &ty) {
                    return Err(error(format!("Incompatible field types or units for {} and {}", columns[0].1, columns[1].1)));
                }
                domain = Some(ty);
                exists = true;
            }
        }
        if !exists { return Err(error(format!("Unknown field {name}"))); }
    }
    Ok(())
}

// Dataset filters can compare columns from opposite sides after the join. At
// that point rows carry values alone, so bind their units while Definitions
// and qualified column names are still available.
fn check_field_pairs(
    expr: &serde_json::Value,
    slot: &impl Fn(&str) -> Option<(usize, usize)>,
    fields: &[Vec<String>; 2],
    defs: [&[Arc<SeedDefinition>]; 2],
) -> Result<(), Error> {
    use serde_json::Value;
    match expr {
        Value::Object(map) => {
            if let Some(left) = expr["field"].as_str()
                && expr["value"]["kind"] == "field"
                && let Some(right) = expr["value"]["value"].as_str()
                && let (Some(a), Some(b)) = (slot(left), slot(right))
            {
                check_domains(defs, [a, b].map(|(side, index)| (side, fields[side][index].as_str())))?;
            } else {
                for part in map.values() { check_field_pairs(part, slot, fields, defs)?; }
            }
        }
        Value::Array(parts) => {
            for part in parts { check_field_pairs(part, slot, fields, defs)?; }
        }
        _ => {}
    }
    Ok(())
}
pub struct Bound {
    dataset: Option<serde_json::Value>,
    queries: [Query; 2],
    slots: Vec<Slot>,
    keys: [Vec<usize>; 2],
    kind: Kind,
}
impl Plan {
    pub fn bind(&self, defs: [&[Arc<SeedDefinition>]; 2]) -> Result<Bound, Error> {
        if self.keys.is_empty() || self.inputs[0].alias == self.inputs[1].alias {
            return Err(error("Expected join keys and distinct aliases"));
        }
        let mut fields: [Vec<String>; 2] = Default::default();
        let mut keys: [Vec<usize>; 2] = Default::default();
        let mut slot = |side: usize, name: &str| {
            if let Some(i) = fields[side].iter().position(|n| n == name) {
                return i;
            }
            fields[side].push(name.to_owned());
            fields[side].len() - 1
        };
        for pair in &self.keys {
            check_domains(defs, [(0, &pair[0]), (1, &pair[1])])?;
            for side in 0..2 {
                keys[side].push(slot(side, &pair[side]));
            }
        }
        let mut slots = vec![];
        let mut names = HashSet::new();
        let mut project = |side: Side, field: &str, name: String| -> Result<(), Error> {
            if !names.insert(name.clone()) {
                return Err(error(format!("Duplicate result column {name}")));
            }
            slots.push(Slot {
                side,
                index: slot(side.index(), field),
                name,
            });
            Ok(())
        };
        if self.columns.is_empty() {
            for side in [Side::Left, Side::Right] {
                let i = side.index();
                let mut seen = HashSet::new();
                for field in defs[i].iter().flat_map(|d| d.query_fields()) {
                    if seen.insert(field.clone()) {
                        project(side, &field, format!("{}.{}", self.inputs[i].alias, field))?;
                    }
                }
            }
        } else {
            for c in &self.columns {
                project(c.side, &c.field, c.name.clone())?;
            }
        }
        if let Some(dataset) = &self.dataset {
            let slot = |name: &str| slots.iter().find(|s| s.name == name).map(|s| (s.side.index(), s.index));
            check_field_pairs(dataset, &slot, &fields, defs)?;
        }
        let query = |i: usize| -> Result<Query, Error> {
            let filters = self.inputs[i]
                .filters
                .iter()
                .map(crate::request::predicate)
                .collect::<Result<Vec<_>, _>>()?;
            let mut query = Query::new().select(fields[i].clone());
            if !filters.is_empty() {
                query = query.filter(Predicate::And(filters));
            }
            crate::query::validate_definition_names(defs[i], &query)?;
            Ok(query)
        };
        Ok(Bound {
            dataset: self.dataset.clone(),
            queries: [query(0)?, query(1)?],
            keys,
            slots,
            kind: self.kind,
        })
    }
}

#[derive(Hash, PartialEq, Eq)]
enum Atom {
    Number(crate::comparison::NumberKey),
    Text(String),
    Bytes(Vec<u8>),
    Bool(bool),
}
type Row = Vec<Cell>;
fn key(row: &Row, slots: &[usize]) -> Result<Option<Vec<Atom>>, Error> {
    let mut key = Vec::with_capacity(slots.len());
    for &i in slots {
        let Cell::Value(v) = &row[i] else {
            return Ok(None);
        };
        key.push(match v {
            Data::Null => return Ok(None),
            Data::Integer(_) | Data::Tag(2 | 3, _) => {
                let (neg, n) = crate::value::magnitude(v)?;
                Atom::Number(crate::comparison::NumberKey::Integer(neg, n))
            }
            Data::Float(f) if f.is_nan() => return Ok(None),
            Data::Float(f) => Atom::Number(crate::comparison::NumberKey::float(*f)),
            Data::Text(v) => Atom::Text(pil_codec::text::fold(v).into_owned()),
            Data::Bytes(v) => Atom::Bytes(v.clone()),
            Data::Bool(v) => Atom::Bool(*v),
            _ => return Err(error("Unsupported join key value")),
        });
    }
    Ok(Some(key))
}
struct Dataset {
    plan: serde_json::Value,
    columns: Vec<String>,
    limit: usize,
    rows: Option<std::vec::IntoIter<serde_json::Value>>,
    retained: Option<MemoryLease>,
}
pub struct Join {
    dataset: Option<Dataset>,
    left: Option<Rows>,
    right: Option<Rows>,
    keys: [Vec<usize>; 2],
    slots: Vec<Slot>,
    kind: Kind,
    groups: HashMap<Vec<Atom>, usize>,
    buckets: Vec<Vec<(Row, MemoryLease)>>,
    current: Option<Row>,
    bucket: Option<usize>,
    position: usize,
    remaining: usize,
    budget: MemoryBudget,
    cancel: [Arc<AtomicBool>; 2],
}
impl Bound {
    pub fn queries(&self) -> &[Query; 2] {
        &self.queries
    }

    pub fn open(
        self,
        budget: MemoryBudget,
        limit: Option<usize>,
        left: impl FnOnce(Query) -> Result<Cursor, Error>,
        right: impl FnOnce(Query) -> Result<Cursor, Error>,
    ) -> Result<Join, Error> {
        let l = Rows::seeds(left(self.queries[0].clone())?);
        let r = Rows::seeds(right(self.queries[1].clone())?);
        self.open_rows(budget, limit, l, r)
    }
    pub fn open_rows(
        self,
        budget: MemoryBudget,
        limit: Option<usize>,
        left: Rows,
        right: Rows,
    ) -> Result<Join, Error> {
        let cancel = [left.cancellation(), right.cancellation()];
        let remaining = limit.unwrap_or(usize::MAX);
        let dataset = self
            .dataset
            .map(|plan| -> Result<Dataset, Error> {
                let fields = self
                    .slots
                    .iter()
                    .map(|s| s.name.clone())
                    .collect::<Vec<_>>();
                let plan = super::dataset::prepare(&plan, &fields).map_err(error)?;
                let visible = plan["result"]["visible"].as_u64().unwrap_or(u64::MAX) as usize;
                let mut columns: Vec<_> = plan["relational"]["selection"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .take(visible)
                    .filter_map(|s| s["alias"].as_str().map(String::from))
                    .collect();
                if columns.is_empty() {
                    columns = self.slots.iter().map(|s| s.name.clone()).collect();
                    columns.sort();
                }
                Ok(Dataset {
                    plan,
                    columns,
                    limit: remaining,
                    rows: None,
                    retained: None,
                })
            })
            .transpose()?;
        let remaining = if dataset.is_some() && remaining != 0 {
            usize::MAX
        } else {
            remaining
        };
        Ok(Join {
            dataset,
            left: (remaining > 0).then_some(left),
            right: (remaining > 0).then_some(right),
            keys: self.keys,
            slots: self.slots,
            kind: self.kind,
            groups: HashMap::new(),
            buckets: vec![],
            current: None,
            bucket: None,
            position: 0,
            remaining,
            budget,
            cancel,
        })
    }
}
impl Join {
    pub fn cancellation(&self) -> [Arc<AtomicBool>; 2] {
        self.cancel.clone()
    }
    pub fn columns(&self) -> Vec<&str> {
        if let Some(d) = &self.dataset {
            return d.columns.iter().map(String::as_str).collect();
        }
        self.slots.iter().map(|s| s.name.as_str()).collect()
    }
    fn check(&self) -> Result<(), Error> {
        if self.cancel.iter().any(|c| c.load(Ordering::Relaxed)) {
            return Err(error("query cancelled"));
        }
        Ok(())
    }
    fn build(&mut self) -> Result<(), Error> {
        let Some(mut right) = self.right.take() else {
            return Ok(());
        };
        while let Some(row) = right.next()? {
            self.check()?;
            let Some(k) = key(&row, &self.keys[1])? else {
                continue;
            };
            // Charge owned values, keys and conservative map/vector growth before retention.
            let bytes = 256
                + row.capacity() * size_of::<Cell>()
                + row
                    .iter()
                    .map(|v| match v {
                        Cell::Value(v) => value_bytes(v),
                        _ => 0,
                    })
                    .sum::<usize>()
                + k.capacity() * size_of::<Atom>()
                + k.iter()
                    .map(|a| match a {
                        Atom::Text(v) => v.capacity(),
                        Atom::Bytes(v) => v.capacity(),
                        _ => 0,
                    })
                    .sum::<usize>();
            let lease = self.budget.reserve(bytes)?;
            let group = *self.groups.entry(k).or_insert_with(|| {
                self.buckets.push(vec![]);
                self.buckets.len() - 1
            });
            self.buckets[group].push((row, lease));
        }
        Ok(())
    }
    pub fn next_row(&mut self) -> Result<Option<Object>, Error> {
        let Some(mut dataset) = self.dataset.take() else {
            return self.raw_row();
        };
        if let Err(e) = self.check() {
            self.clear_raw();
            return Err(e);
        }
        if dataset.plan["result"].is_null() && dataset.plan["relational"]["groupBy"].is_null() {
            let mut output = None;
            while dataset.limit > 0 {
                let Some(row) = self.raw_row()? else { break };
                if let Some(row) = super::dataset::project(row, &dataset.plan)? {
                    output = Some(row);
                    dataset.limit -= 1;
                    break;
                }
            }
            if dataset.limit == 0 {
                self.clear_raw();
            }
            self.dataset = Some(dataset);
            return Ok(output);
        }
        if dataset.rows.is_none() && dataset.limit != 0 {
            let mut reducer = super::Reducer::new(&dataset.plan)
                .map_err(error)?
                .memory_budget(self.budget.clone());
            while let Some(row) = self.raw_row()? {
                super::dataset::push(&mut reducer, row, None)?;
            }
            let mut result = reducer.finish().map_err(error)?;
            let mut rows = std::mem::take(
                result["rows"]
                    .as_array_mut()
                    .ok_or_else(|| error("Missing dataset rows"))?,
            );
            rows.truncate(dataset.limit);
            dataset.retained = Some(
                self.budget
                    .reserve(rows.iter().map(super::json_bytes).sum())?,
            );
            dataset.rows = Some(rows.into_iter());
        }
        let row = dataset
            .rows
            .as_mut()
            .and_then(Iterator::next)
            .map(|r| {
                dataset
                    .columns
                    .iter()
                    .zip(r.as_array().unwrap())
                    .filter(|(_, v)| v.get("$absent").is_none())
                    .map(|(name, v)| Ok((name.clone(), super::dataset::native(v)?)))
                    .collect::<Result<Object, Error>>()
            })
            .transpose()?;
        if dataset.rows.as_ref().is_some_and(|rows| rows.len() == 0) {
            dataset.rows = Some(Vec::new().into_iter());
            dataset.retained = None;
        }
        self.dataset = Some(dataset);
        Ok(row)
    }
    fn raw_row(&mut self) -> Result<Option<Object>, Error> {
        if self.remaining == 0 {
            return Ok(None);
        }
        let result = self.advance();
        if self.remaining == 0 || !matches!(result, Ok(Some(_))) {
            self.clear_raw();
        }
        result
    }
    fn clear_raw(&mut self) {
        self.remaining = 0;
        self.groups = HashMap::new();
        self.buckets = Vec::new();
        self.current = None;
        self.right = None;
        self.left = None;
    }
    fn advance(&mut self) -> Result<Option<Object>, Error> {
        self.check()?;
        loop {
            if self.current.is_none() {
                let Some(row) = self.left.as_mut().unwrap().next()? else {
                    return Ok(None);
                };
                self.check()?;
                self.build()?;
                if self.groups.is_empty() && self.kind == Kind::Inner {
                    return Ok(None);
                }
                self.bucket = key(&row, &self.keys[0])?.and_then(|k| self.groups.get(&k).copied());
                if self.bucket.is_none() && self.kind == Kind::Inner {
                    continue;
                }
                self.current = Some(row);
                self.position = 0;
            }
            let right = self.bucket.map(|g| &self.buckets[g][self.position].0);
            let row = self
                .slots
                .iter()
                .filter_map(|s| {
                    let value = match s.side {
                        Side::Left => &self.current.as_ref().unwrap()[s.index],
                        Side::Right => match right {
                            Some(r) => &r[s.index],
                            None => return Some((s.name.clone(), Data::Null)),
                        },
                    };
                    match value {
                        Cell::Value(v) => Some((s.name.clone(), v.clone())),
                        Cell::Absent => None,
                    }
                })
                .collect();
            self.position += 1;
            self.remaining -= 1;
            if self
                .bucket
                .is_none_or(|i| self.position == self.buckets[i].len())
            {
                self.current = None;
            }
            return Ok(Some(row));
        }
    }
}
