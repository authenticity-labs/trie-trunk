//! State is interned at seal. Spools and open PACs retain the submitted PIL.
use super::*;
use crate::{
    LeafTrie, SeedDefinition,
    registration::{LeafWriter, Leaves, Snapshot},
};
use pil_codec::api::{FieldBytes, NativeValue, Pill, PillView};
use std::{borrow::Cow, sync::Arc};

use crate::statistics::{EventLayout as Layout, Rules, StatePeriods, StateTrie};

#[derive(Default)]
pub struct StatePaths(BTreeMap<u16, Path>);

struct Path {
    layout: Layout,
    initial: StateTrie,
    compiled: (Vec<u16>, Arc<Rules>),
}

impl StatePaths {
    pub fn registered(trie: &Snapshot, branch: u16, scope: &Packs) -> Result<Self, Error> {
        let registry = trie.definitions().map_err(|e| error(e.to_string()))?;
        let mut paths = BTreeMap::new();
        for id in trie.storage_versions(branch).map_err(error)? {
            let def = scope.definition(id)?;
            let spec = registry.resources().iter().find(|r| r.branch == id)
                .and_then(|r| r.binding.get("state_trie"));
            if spec.is_some() || def.annotations.iter().flatten().any(|tag| matches!(tag.as_str(), "@log" | "@event")) {
                let initial = spec.cloned().map(serde_json::from_value).transpose()
                    .map_err(|e| error(e.to_string()))?.unwrap_or_default();
                let (fields, edges) = Self::measured(def, &initial)?;
                paths.insert(id, Path {layout: Layout::new(def)?, initial, compiled: (fields, Arc::new(edges)) });
            }
        }
        Ok(Self(paths))
    }
    pub(crate) fn compile(
        def: &SeedDefinition,
        path: &serde_json::Value,
    ) -> Result<Vec<u16>, Error> {
        let index = IndexFields::from_definition(def)?;
        let mut ordinals = Vec::new();
        for name in path
            .as_array()
            .ok_or_else(|| error("state path must be a field-name array"))?
        {
            let field = name
                .as_str()
                .and_then(|name| def.rx.field_ordinal(name))
                .ok_or_else(|| error("unregistered state path field"))?;
            let ordinal = u16::try_from(field).map_err(|_| Error::Overflow)?;
            if index.contains(field) || ordinals.contains(&ordinal) {
                return Err(error("repeated or reserved state path field"));
            }
            ordinals.push(ordinal);
        }
        Ok(ordinals)
    }
    pub(crate) fn profile(
        def: &SeedDefinition,
        spec: &serde_json::Value,
    ) -> Result<(Vec<u16>, Rules), Error> {
        let plan: StateTrie =
            serde_json::from_value(spec.clone()).map_err(|e| error(e.to_string()))?;
        Self::measured(def, &plan)
    }
    fn measured(def: &SeedDefinition, plan: &StateTrie) -> Result<(Vec<u16>, Rules), Error> {
        let path = Self::compile(def, &serde_json::json!(plan.path))?;
        let rules = Rules::compile(plan, |depth, literal| {
            let field = path[depth];
            if literal.len() > 1024 {
                return Err(error("State literal exceeds limit"));
            }
            let raw = serde_json::from_str(literal).map_err(|e| error(e.to_string()))?;
            let value = crate::ports::import::data(raw)?;
            if !matches!(
                value,
                ciborium::Value::Text(_)
                    | ciborium::Value::Bool(_)
                    | ciborium::Value::Integer(_)
                    | ciborium::Value::Tag(2 | 3, _)
            ) {
                return Err(error("Expected a scalar state value"));
            }
            let i = usize::from(field);
            let mut pill = def.rx.dispense();
            pill.set_native(i, Some(value))?;
            pill.cap()?;
            let bytes = pill.bytes()?;
            let mut decoder = def.rx.decoder();
            let row = decoder.read(&bytes)?;
            let FieldBytes::Bytes(b) = row.field(i)? else {
                return Err(error("Missing state value"));
            };
            Ok(direct(&row, i, b)?.as_ref().into())
        })?;
        Ok((path, rules))
    }
    pub fn is_empty(&self) -> bool { self.0.is_empty() }
}
type ValueEdges = HashMap<Arc<[u8]>, u16>;

struct Root {
    branch: u16,
    path: Vec<u16>,
    trie: LeafTrie,
    definition: Arc<SeedDefinition>,
    edges: HashMap<(u16, u16), ValueEdges>,
    shape_ids: crate::storage::shape::ShapeWriter,
    initial_shapes:usize,
    last_shape:u16,
    initial: usize,
    registered: bool,
    counts: BTreeMap<u16,u32>,
}

// FieldBytes may be an adaptive integer or dictionary ordinal in a source PIL.
// Read those through the codec before externalizing the direct field value.
pub(crate) fn direct<'a>(row: &'a PillView<'_>, i: usize, bytes: &'a [u8]) -> Result<Cow<'a, [u8]>, Error> {
    use pil_codec::{Scalar::*, Type, Value};
    let f = &row.prescription().definition().fields()[i];
    if !f.values.is_empty() {
        if let NativeValue::Scalar(Value::String(s)) = row.native_value(i)? {
            return Ok(Cow::Borrowed(s.as_bytes()));
        }
    }
    if let Type::Scalar(k @ (U16 | U32 | U64 | I16 | I32 | I64)) = f.kind {
        if bytes.len() != k.width().unwrap() {
            let v = match row.native_value(i)? {
                NativeValue::Scalar(Value::U64(v)) => v,
                NativeValue::Scalar(Value::U32(v)) => v.into(),
                NativeValue::Scalar(Value::U16(v)) => v.into(),
                NativeValue::Scalar(Value::I64(v)) => v as u64,
                NativeValue::Scalar(Value::I32(v)) => v as u64,
                NativeValue::Scalar(Value::I16(v)) => v as u64,
                _ => return Err(error("invalid adaptive state integer")),
            };
            return Ok(Cow::Owned(v.to_le_bytes()[..k.width().unwrap()].to_vec()));
        }
    }
    Ok(Cow::Borrowed(bytes))
}

impl Root {
    fn store(
        &mut self,
        pill: Pill<'_>,
        out: &mut SeedPack<'_>,
        shape_bytes: &mut usize,
    ) -> Result<u16, Error> {
        let raw = pill.bytes()?;
        let mut decoder = self.definition.rx.decoder();
        let row = decoder.read(&raw)?;
        self.last_shape=self.trie.shapes.intern(&row, &mut self.shape_ids, shape_bytes)?;
        let mut parent = 0;
        let mut depth = 0;
        let mut null_end = None;
        for &field in &self.path {
            let raw = match row.field(field as usize)? {
                FieldBytes::Bytes(raw) => raw,
                FieldBytes::Null => { null_end = self.trie.null_end(parent,field); depth += usize::from(null_end.is_some()); break; }
                FieldBytes::Absent => break,
            };
            let value = direct(&row, field as usize, raw)?;
            let Some(&id) = self.edges.get(&(parent, field)).and_then(|e| e.get(value.as_ref())) else { break };
            parent = id;
            depth += 1;
        }
        if depth == 0 {
            out.load(pill)?;
            return self.trie.terminal(0).ok_or_else(|| error("Missing fallback terminal"));
        }
        let mut values = Vec::with_capacity(self.definition.rx.definition().fields().len());
        for i in 0..self.definition.rx.definition().fields().len() {
            let field = if self.path[..depth].contains(&(i as u16)) {
                None
            } else {
                match row.field(i)? {
                    FieldBytes::Absent => None,
                    FieldBytes::Null => Some(None),
                    FieldBytes::Bytes(b)
                        if self.definition.rx.definition().is_variable_integer(i) =>
                    {
                        Some(Some(Cow::Borrowed(b)))
                    }
                    FieldBytes::Bytes(b) => Some(Some(direct(&row, i, b)?)),
                }
            };
            values.push(field);
        }
        let fields: Vec<_> = values
            .iter()
            .map(|f| match f {
                None => FieldBytes::Absent,
                Some(None) => FieldBytes::Null,
                Some(Some(b)) => FieldBytes::Bytes(b),
            })
            .collect();
        out.load(self.definition.rx.bind(Fill::Fields(&fields))?)?;
        null_end.or_else(|| self.trie.terminal(parent)).ok_or_else(|| error("Missing state terminal"))
    }
}

pub(super) struct Forest {
    writer: LeafWriter,
    roots: Vec<Root>,
    shape_bytes: usize,
    branches: HashMap<u16, usize>,
}
impl Forest {
    pub(super) fn shape(&self,branch:u16)->u16 {self.branches.get(&branch).map_or(0,|&i|self.roots[i].last_shape)}
    pub(super) fn store(
        &mut self,
        branch: u16,
        pill: Pill<'_>,
        out: &mut SeedPack<'_>,
    ) -> Result<u16, Error> {
        if let Some(&i) = self.branches.get(&branch) {
            let root = &mut self.roots[i];
            let leaf = root.store(pill, out, &mut self.shape_bytes)?;
            *root.counts.entry(leaf).or_default() += 1;
            Ok(leaf)
        } else {
            out.load(pill)?;
            Ok(0)
        }
    }
    fn new(
        paths: &StatePaths,
        at: u64,
        mut periods: Option<&mut StatePeriods>,
        hour: &super::Hour<'_>,
        scope: &Packs,
        leaves: &Leaves<'_>,
        bytes: &[u8],
        maximum: usize,
    ) -> Result<Self, Error> {
        let dir = leaves.directory(bytes)?;
        let writer = leaves.resume(bytes)?;
        let mut roots: Vec<Root> = Vec::new();
        let mut branches = HashMap::new();
        let mut room = maximum.saturating_sub(bytes.len());
        for (&branch, path) in &paths.0 {
            if !hour.rows.iter().any(|&(_, id)| id == branch) { continue; }
            let definition = scope.definition(branch)?.clone();
            let plan = match periods.as_deref_mut() {
                Some(periods) => &periods.begin(branch, at, &path.initial, |s| path.layout.finish(s)).active,
                None => &path.initial,
            };
            if plan.path.is_empty() { continue; }
            let (path, rules) = if plan == &path.initial {
                path.compiled.clone()
            } else {
                let (fields, edges) = StatePaths::measured(&definition, plan)?;
                (fields, Arc::new(edges))
            };
            let mut trie = writer.nodes(branch)?;
            let initial_shapes=trie.shapes.len();
            let shape_ids=trie.shapes.writer();
            let initial = trie.len();
            let prior = dir.roots.iter().find(|r| r.definition == definition.digest);
            let index = roots.len();
            let frozen = prior.is_some_and(|r| r.frozen)
                || (prior.is_none() && dir.roots.last().is_some_and(|r| {
                    writer.definitions.values().any(|d| d.digest == r.definition && d.version > definition.version)
                }));
            let mut edges = HashMap::<_, ValueEdges>::new();
            rules.install(
                &path,
                &mut trie,
                frozen,
                &mut room,
                |parent, field, value, id| {
                    edges
                        .entry((parent, field))
                        .or_default()
                        .insert(value.clone(), id);
                    Ok(())
                },
            )?;
            if !frozen && edges.is_empty() {
                return Err(error("Sampled event state trie has no usable edges"));
            }
            roots.push(Root {branch, path, initial, trie, shape_ids, initial_shapes,last_shape:0, edges, definition, counts:BTreeMap::new(), registered: prior.is_some()});
            branches.insert(branch, index);
        }
        if let Some(periods) = periods {
            let mut reader = hour.pack.reader();
            for (i, &(_, branch)) in hour.rows.iter().enumerate() {
                if let Some(path) = paths.0.get(&branch) {
                    let stats = periods.evidence(branch).ok_or_else(|| error("Missing state observation period"))?;
                    path.layout.observe(stats, &reader.get(i)?)?;
                }
            }
        }
        Ok(Self {
            writer,
            roots,
            shape_bytes: room,
            branches,
        })
    }
    fn finish(mut self, hour:u64) -> Result<Option<Vec<u8>>, Error> {
        self.roots
            .sort_by_key(|r| (!r.registered, r.definition.version));
        let mut changed = false;
        for root in self.roots {
            if root.trie.len() != root.initial {
                self.writer.register(root.branch)?;
                self.writer.append(&root.trie)?;
                changed = true;
            }
            if root.trie.shapes.len()!=root.initial_shapes {
                self.writer.inner.shapes(&root.definition,root.trie.shapes)?;
                changed=true;
            }
            changed |= self.writer.frequencies(root.branch,hour,root.counts)?;
        }
        changed.then(|| self.writer.publish()).transpose()
    }
}
#[cfg(feature = "compression")]
impl OwnedIngress {
    pub fn publish_factored(
        &mut self,
        hour: u64,
        now: u64,
        time: &[u8],
        footer: &[u8],
        length: u64,
        compression: Option<crate::Compression>,
        leaves: &Leaves<'_>,
        bytes: &[u8],
        maximum: usize,
        periods: Option<&mut StatePeriods>,
    ) -> Result<(publication::Publication, Option<Vec<u8>>), Error> {
        let source = self
            .live
            .hours
            .get(&hour)
            .ok_or_else(|| error("unknown open hour"))?;
        let mut forest = Forest::new(
            &self.state_paths,
            hour,
            periods,
            source,
            &self.scope,
            leaves,
            bytes,
            maximum,
        )?;
        let publication = self.publish_using(
            hour,
            now,
            time,
            footer,
            length,
            compression,
            Some(&mut forest),
        )?;
        Ok((publication, forest.finish(hour)?))
    }
}
