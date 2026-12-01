use crate::{Cell, Error, HourIndex, LeafTrie, SeedDefinition, StorageBinding, error, value};
use ciborium::Value as Data;
use std::{collections::HashMap, sync::Arc};

/// Prepared equality on a selected JPath. An uncovered leaf must read the object.
pub struct ObjectEquality {
    definition: Arc<SeedDefinition>,
    field: usize,
    expected: Data,
}
impl ObjectEquality {
    pub fn new(definition: Arc<SeedDefinition>, path: &str, expected: Data) -> Result<Self, Error> {
        let field = definition
            .state_fields
            .ordinal(path)
            .ok_or_else(|| error("unknown object state path"))?;
        Ok(Self {
            definition,
            field,
            expected,
        })
    }
    pub fn on_leaf(&self, tree: &LeafTrie, id: u16) -> Result<Option<bool>, Error> {
        if !tree.matches_definition(&self.definition) {
            return Err(error("object predicate outside leaf root"));
        }
        match tree.value(id, self.field)? {
            None => Ok(None),
            Some(v) => Ok(Some(
                matches!(value::own(v)?, Cell::Value(actual) if actual == self.expected),
            )),
        }
    }
    pub fn on_object(&self, object: &Data) -> Result<bool, Error> {
        Ok(self.definition.state_fields.get(
            self.field,
            object
                .as_map()
                .ok_or_else(|| error("expected a projected object"))?,
        ) == Some(&self.expected))
    }
}

/// Decisions are scoped to this immutable leaf snapshot and predicate.
pub struct ProjectedScan<'a> {
    predicate: &'a ObjectEquality,
    leaves: &'a LeafTrie,
    decisions: HashMap<u16, Option<bool>>,
}

pub struct CandidateRow {
    pub ordinal: usize,
    pub time: u64,
    pub leaf: u16,
    pub exact: bool,
}

impl ObjectEquality {
    pub fn scan<'a>(&'a self, leaves: &'a LeafTrie) -> Result<ProjectedScan<'a>, Error> {
        if !leaves.matches_definition(&self.definition) {
            return Err(error("object predicate outside leaf root"));
        }
        Ok(ProjectedScan {
            predicate: self,
            leaves,
            decisions: HashMap::new(),
        })
    }
}

impl ProjectedScan<'_> {
    /// Skip exact negatives before opening any PAC. Partial paths require
    /// evaluation against the resolved projection, including inherited values.
    pub fn candidates<'a>(
        &'a mut self,
        hour: &'a HourIndex,
    ) -> impl Iterator<Item = Result<CandidateRow, Error>> + 'a {
        (0..hour.row_count()).filter_map(move |ordinal| {
            let (time, leaf) = match hour.time_leaf(ordinal) {
                Ok(v) => v,
                Err(e) => return Some(Err(e)),
            };
            let decision = match self.decisions.entry(leaf) {
                std::collections::hash_map::Entry::Occupied(e) => *e.get(),
                std::collections::hash_map::Entry::Vacant(e) => {
                    match self.predicate.on_leaf(self.leaves, leaf) {
                        Ok(v) => *e.insert(v),
                        Err(err) => return Some(Err(err)),
                    }
                }
            };
            (decision != Some(false)).then_some(Ok(CandidateRow {
                ordinal,
                time,
                leaf,
                exact: decision == Some(true),
            }))
        })
    }
}
