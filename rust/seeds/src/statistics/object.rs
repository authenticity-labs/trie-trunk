//! Model complete object projections. Sparse changes must be resolved before
//! observation; an omitted change member says nothing about the projected state.
use super::{Field, Profile, StateTrie, Statistics, text_literal};
use crate::{Error, LeafTrie, SeedDefinition, error, value};
use ciborium::Value as Data;
use pil_codec::api::FieldBytes;
use std::{collections::HashMap, sync::Arc};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ObjectDepth {
    Flat,
    OneChild,
}

pub struct ObjectStatistics {
    definition: Arc<SeedDefinition>,
    pub(crate) eligible: Vec<usize>,
    sampled: Vec<usize>,
    stats: Statistics,
}

pub(super) fn literal(v: &Data) -> Option<String> {
    match v {
        Data::Text(s) => text_literal(s),
        Data::Bool(b) => Some(b.to_string()),
        Data::Integer(n) => Some(i128::from(*n).to_string()),
        Data::Tag(2 | 3, _) => {
            let (negative, n) = value::magnitude(v).ok()?;
            Some(if negative {
                format!("-{n}")
            } else {
                n.to_string()
            })
        }
        _ => None,
    }
}

impl ObjectStatistics {
    pub fn new(definition: Arc<SeedDefinition>, depth: ObjectDepth) -> Self {
        let eligible = definition
            .state_fields
            .fields
            .iter()
            .enumerate()
            .filter_map(|(i, f)| {
                (i <= usize::from(u16::MAX)
                    && f.kind.is_some()
                    && (depth == ObjectDepth::OneChild || f.parent.is_none()))
                .then_some(i)
            })
            .collect();
        let sampled = definition.state_fields.fields.iter().enumerate()
            .filter_map(|(i, field)| (depth == ObjectDepth::OneChild || field.parent.is_none()).then_some(i))
            .collect();
        Self {
            sampled,
            definition,
            eligible,
            stats: Statistics::default(),
        }
    }
    pub fn observe(&mut self, object: &Data) -> Result<(), Error> {
        Self::observe_fields(&self.definition, &self.sampled, &mut self.stats, object)
    }
    pub(crate) fn observe_into(&self, stats: &mut Statistics, object: &Data) -> Result<(), Error> {
        Self::observe_fields(&self.definition, &self.eligible, stats, object)
    }
    fn observe_fields(def: &SeedDefinition, eligible: &[usize], stats: &mut Statistics, object: &Data) -> Result<(), Error> {
        let m = object
            .as_map()
            .ok_or_else(|| error("expected a projected object"))?;
        let paths = &def.state_fields;
        let mut candidates = Vec::new();
        for &i in eligible {
            if let Some(v) = paths.get(i, m) {
                if let Data::Text(text) = v {
                    stats.observe_text_shape(&paths.fields[i].path, text);
                }
                stats.observe_cell(
                    &paths.fields[i].path,
                    v.is_null(),
                    literal(v),
                    &mut candidates,
                );
            }
        }
        stats.end_record(candidates);
        Ok(())
    }
    pub fn finish(mut self) -> Profile {
        let stats = std::mem::take(&mut self.stats);
        self.field_profile(stats, &self.sampled)
    }
    pub(crate) fn profile(&self, stats: Statistics) -> Profile {
        self.field_profile(stats, &self.eligible)
    }
    fn field_profile(&self, stats: Statistics, fields: &[usize]) -> Profile {
        stats.finish(fields.iter().map(|&i| {
            let f = &self.definition.state_fields.fields[i];
            let (kind, categorical) = f.kind.unwrap_or(("other", false));
            Field {
                name: &f.path,
                kind,
                categorical,
            }
        }))
    }
}

/// Inputs needed from the preceding revision for placement and monthly statistics.
/// A supplied top-level member replaces that member, including any nested fields.
pub struct PriorFields<'a> {
    pub(crate) tree: &'a LeafTrie,
    pub(crate) fields: &'a [usize],
    pub(crate) change: &'a [(Data, Data)],
}

impl<'a> PriorFields<'a> {
    pub fn new(tree: &'a LeafTrie, fields: &'a [usize], change: &'a [(Data,Data)]) -> Self {
        Self { tree, fields, change }
    }

    pub fn inherited(&self, leaf: u16) -> Result<(std::collections::BTreeMap<String, Data>, std::collections::BTreeSet<String>), Error> {
        let paths = &self.tree.definition.state_fields;
        let mut known = std::collections::BTreeMap::new();
        let mut needed = std::collections::BTreeSet::new();
        for &i in self.fields {
            let field = &paths.fields[i];
            let parent = &paths.fields[field.parent.unwrap_or(i)].name;
            if self.change.iter().any(|(k,_)| k.as_text() == Some(parent)) { continue; }
            let Some(crate::Cell::Value(v)) = self.tree.value(leaf,i)?.map(value::own).transpose()? else {
                needed.insert(parent.clone());
                continue;
            };
            if field.parent.is_some() {
                let child = known.entry(parent.clone()).or_insert_with(|| Data::Map(Vec::new()));
                child.as_map_mut().ok_or_else(|| error("invalid state child"))?.push((field.name.clone().into(),v));
            } else {
                known.insert(parent.clone(), v);
            }
        }
        for key in &needed { known.remove(key); }
        Ok((known, needed))
    }
}
pub struct ObjectPlacement {
    definition: Arc<SeedDefinition>,
    pub(crate) path: Vec<usize>,
    edges: HashMap<(u16, String), u16>,
    reordered: HashMap<Vec<String>, u16>,
    terminals: HashMap<u16, u16>,
    nulls: HashMap<(u16,usize),u16>,
}

impl ObjectPlacement {
    /// Append the measured value edges to this registered root. Existing rows
    /// keep their immutable leaf addresses, including combinations measured in a different order.
    pub fn prepare(
        definition: Arc<SeedDefinition>,
        plan: &StateTrie,
        tree: &mut LeafTrie,
    ) -> Result<Self, Error> {
        Self::from_plan(definition, plan, tree, true)
    }
    pub(crate) fn from_plan(
        definition: Arc<SeedDefinition>,
        plan: &StateTrie,
        tree: &mut LeafTrie,
        extend: bool,
    ) -> Result<Self, Error> {
        if !tree.matches_definition(&definition) || plan.path.is_empty() != plan.edges.is_empty() {
            return Err(error("invalid object state plan"));
        }
        let mut path = Vec::new();
        for name in &plan.path {
            let i = definition
                .state_fields
                .ordinal(name)
                .filter(|&i| {
                    definition.state_fields.fields[i].kind.is_some() && i <= usize::from(u16::MAX)
                })
                .ok_or_else(|| error("ineligible object state field"))?;
            if path.contains(&i) {
                return Err(error("repeated object state field"));
            }
            path.push(i);
        }
        let mut updated = tree.clone();
        let mut edges = HashMap::new();
        let ordinals: Vec<_> = path.iter().map(|&i| i as u16).collect();
        let rules = super::Rules::compile(plan, |depth, raw| {
            Self::encode(&definition, path[depth], raw)
        })?;
        let mut routes = HashMap::from([(0, (0, true))]);
        let mut reordered = HashMap::new();
        let mut positions = Vec::new();
        // Preserve previously measured routes that were quiet this period.
        for (parent, field, _, id) in tree.edges() {
            let (physical_depth, parent_ordered) = routes[&parent];
            let ordered = parent_ordered && path.get(physical_depth) == Some(&usize::from(field));
            routes.insert(id, (physical_depth + 1, ordered));
            if physical_depth >= path.len() {
                continue;
            }
            if ordered {
                if let Some(crate::Cell::Value(v)) = tree
                    .value(id, usize::from(field))?
                    .map(value::own)
                    .transpose()?
                    && let Some(key) = literal(&v)
                {
                    edges.insert((parent, key), id);
                    if let Some(&next) = path.get(physical_depth + 1) {
                        positions.push((id, next));
                    }
                }
            } else if physical_depth + 1 == path.len() {
                let mut key = Vec::new();
                for &f in &path {
                    let Some(crate::Cell::Value(v)) =
                        tree.value(id, f)?.map(value::own).transpose()?
                    else {
                        break;
                    };
                    let Some(v) = literal(&v) else { break };
                    key.push(v);
                }
                if key.len() == path.len() {
                    reordered.insert(key, id);
                }
            }
        }
        let mut installed = Vec::new();
        let mut room = usize::MAX;
        rules.install(
            &ordinals,
            &mut updated,
            !extend,
            &mut room,
            |parent, field, _, id| {
                installed.push((parent, usize::from(field), id));
                Ok(())
            },
        )?;
        let levels: HashMap<_, _> = path.iter().enumerate().map(|(d, &f)| (f, d)).collect();
        for (parent, field, id) in installed {
            let Some(crate::Cell::Value(v)) =
                updated.value(id, field)?.map(value::own).transpose()?
            else {
                return Err(error("missing object state value"));
            };
            edges.insert(
                (
                    parent,
                    literal(&v).ok_or_else(|| error("invalid object state value"))?,
                ),
                id,
            );
            if let Some(&next) = path.get(levels[&field] + 1) {
                positions.push((id, next));
            }
        }
        if let Some(&first) = path.first() {
            positions.push((0, first));
        }
        let nulls = positions
            .into_iter()
            .filter_map(|(parent, f)| {
                updated
                    .null_end(parent, f as u16)
                    .map(|id| ((parent, f), id))
            })
            .collect();
        let terminals = (0..=updated.len() as u16)
            .filter_map(|id| updated.terminal(id).map(|end| (id, end)))
            .collect();
        *tree = updated;
        Ok(Self {
            definition,
            path,
            edges,
            reordered,
            terminals,
            nulls,
        })
    }
    fn encode(def: &SeedDefinition, i: usize, literal: &str) -> Result<Arc<[u8]>, Error> {
        let f = &def.state_fields.fields[i];
        let v = match f.kind.map(|(kind, _)| kind) {
            Some("uint" | "int") => pil_codec::native_integer_text(literal)?,
            Some("tstr") => {
                Data::Text(serde_json::from_str(literal).map_err(|e| error(e.to_string()))?)
            }
            Some("bool") => Data::Bool(literal.parse::<bool>().map_err(|e| error(e.to_string()))?),
            _ => return Err(error("ineligible object state literal")),
        };
        let mut pill = def.rx.dispense();
        let physical = f.parent.unwrap_or(i);
        if f.parent.is_some() {
            pill.set_native(physical, Some(Data::Map(vec![(f.name.clone().into(), v)])))?;
        } else {
            pill.set_native(i, Some(v))?;
        }
        pill.cap()?;
        let bytes = pill.bytes()?;
        let mut decoder = def.rx.decoder();
        let row = decoder.read(&bytes)?;
        let FieldBytes::Bytes(raw) = row.field(physical)? else {
            return Err(error("missing state literal"));
        };
        Ok(crate::registration::ingress::direct(&row, physical, raw)?
            .as_ref()
            .into())
    }
    pub fn leaf(&self, object: &Data) -> Result<u16, Error> {
        let m = object
            .as_map()
            .ok_or_else(|| error("expected a projected object"))?;
        let mut leaf = 0;
        for &i in &self.path {
            let cell = self.definition.state_fields.get(i, m);
            if cell.is_some_and(Data::is_null)
                && let Some(id) = self.nulls.get(&(leaf, i))
            {
                return Ok(*id);
            }
            let Some(v) = cell.and_then(literal) else {
                break;
            };
            let Some(&id) = self.edges.get(&(leaf, v)) else {
                break;
            };
            leaf = id;
        }
        if !self.reordered.is_empty() {
            let key: Option<Vec<_>> = self
                .path
                .iter()
                .map(|&f| self.definition.state_fields.get(f, m).and_then(literal))
                .collect();
            if let Some(id) = key.and_then(|k| self.reordered.get(&k)) {
                leaf = *id;
            }
        }
        if self.path.is_empty() && self.terminals.is_empty() {
            return Ok(0);
        }
        self.terminals
            .get(&leaf)
            .copied()
            .ok_or_else(|| error("Missing object state terminal"))
    }
}
