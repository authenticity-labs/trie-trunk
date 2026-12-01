//! Rehydrate compact rows using the same UUID posting, time row and typed leaf
//! for both point reads and search index rebuilds.
use trunk_uuid_index::positional::FileExt;
use super::{Collection, Hours, writer::Pods};
use crate::{
    Node, Result,
    read::{bounded, within},
};
use ciborium::Value as Data;
use data_seeds::{
    HourIndex, IndexFields, Object, SeedPackSnapshot, TIME_HOUR_MS, TimeLeaf, TimeTrie,
    registration::revision::projection::{IndexedChange, Projection},
};
use std::{
    collections::{BTreeMap, HashMap},
    fs::File,
    ops::Range,
    sync::Arc,
};

pub(super) struct RowIndex {
    first: usize,
    index: HourIndex,
}

pub(super) struct Reader<'a> {
    collection: &'a Collection,
    node: &'a Node,
    rows: Option<File>,
    models: HashMap<Vec<u8>, Projection>,
}
impl<'a> Reader<'a> {
    pub fn new(collection: &'a Collection, node: &'a Node) -> Self {
        Self {
            collection,
            node,
            rows: None,
            models: HashMap::new(),
        }
    }
    pub fn index(
        &mut self,
        pack: &SeedPackSnapshot,
        leaf: TimeLeaf,
        range: Range<usize>,
    ) -> Result<Option<RowIndex>> {
        if !pack.headers().contains_key("seed.presence") {
            return Ok(None);
        }
        if self.rows.is_none() {
            let stem = self
                .collection
                .path
                .strip_suffix(".pods")
                .ok_or("Invalid object store")?;
            self.rows = Some(File::open(within(
                &self.node.root,
                &format!("{stem}.rows.indx"),
            )?)?);
        }
        if leaf.count != pack.len() as u64 {
            return Err("Object hour count mismatch".into());
        }
        if range.is_empty() || range.end > pack.len() {
            return Err("Invalid object posting range".into());
        }
        let width = HourIndex::ROW_BYTES;
        let offset = leaf
            .start
            .checked_mul(width as u64)
            .ok_or("Invalid object row address")?;
        let len = (range.len() + 1)
            .checked_mul(width)
            .ok_or("Invalid object index length")?;
        let file = self.rows.as_ref().unwrap();
        let mut bytes = vec![0; len];
        if range.start == 0 {
            file.read_exact_at(&mut bytes, offset)?;
        } else {
            file.read_exact_at(&mut bytes[..width], offset)?;
            let start = offset
                .checked_add(((range.start + 1) * width) as u64)
                .ok_or("Invalid object row address")?;
            file.read_exact_at(&mut bytes[width..], start)?;
        }
        let index = HourIndex::open(
            Arc::new(bytes),
            0..len,
            leaf.hour,
            IndexFields::from_definition(pack.definition_at(range.start)?)?,
        )?;
        Ok(Some(RowIndex {
            first: range.start,
            index,
        }))
    }
    pub fn row(
        &mut self,
        pack: &SeedPackSnapshot,
        index: Option<&RowIndex>,
        i: usize,
        id: [u8; 16],
        revision: u32,
    ) -> Result<Object> {
        let Some(index) = index else {
            return Ok(pack.revision_object(i)?.1);
        };
        let envelope = pack.definition_at(i)?;
        if !self.models.contains_key(envelope.digest()) {
            let (_, branch) = self
                .collection
                .types
                .get(&crate::presentation::hex(envelope.digest()))
                .ok_or("Missing object binding")?;
            let trie = &self.collection.trie;
            let route = trie.route(*branch)?;
            let leaves = trie.branches().select([*branch]).leaves()?;
            let raw = bounded(&within(&self.node.root, &route.leaf_path()?)?, 16 << 20)?;
            let object = trie.registered().definition(route.definition)?;
            let tree = if leaves
                .directory(&raw)?
                .roots
                .iter()
                .any(|r| r.definition == object.digest())
            {
                leaves.read(&raw)?
            } else {
                Arc::new(leaves.nodes()?)
            };
            self.models.insert(
                envelope.digest().to_vec(),
                Projection::new(envelope.clone(), object, tree)?,
            );
        }
        let (time, leaf) = index.index.time_leaf(
            i.checked_sub(index.first)
                .ok_or("Invalid object row ordinal")?,
        )?;
        Ok(self.models[envelope.digest()].read_indexed(
            pack,
            i,
            IndexedChange {
                object: id,
                revision,
                time,
                leaf,
            },
        )?)
    }
}

impl Pods {
    pub(crate) fn prior(
        &self,
        node: &Node,
        branch: u16,
        id: [u8; 16],
        through: u32,
        time: &TimeTrie,
        fields: data_seeds::statistics::object::PriorFields<'_>,
    ) -> Result<Option<Data>> {
        let snap = self.index.snapshot();
        let route = node.trie().route(branch)?;
        let locate = |revision| -> Result<_> {
            let mut address = None;
            for (binding, _, _) in snap.sources() {
                if binding.generation != time.header().generation {
                    continue;
                }
                if let Some(at) = snap.get(binding, id, revision)? {
                    if address.is_some() {
                        return Err("Duplicate indexed revision".into());
                    }
                    address = Some((binding.minor, at));
                }
            }
            Ok(address)
        };
        let Some((minor, at)) = locate(through)? else {
            return Ok(None);
        };
        let hour = time.header().origin + (at >> 32) * TIME_HOUR_MS;
        let slot = time.leaf(hour)?.ok_or("Missing preceding revision hour")?;
        let record = u64::from(at as u32);
        if record == 0 || record > slot.count {
            return Err("Bad preceding revision address".into());
        }
        let pods = route.pods()?.ok_or("Missing collection path")?;
        let path = pods
            .strip_suffix(".pods")
            .ok_or("Invalid collection path")?;
        let rows = File::open(within(&node.root, &format!("{path}.rows.indx"))?)?;
        let mut row = [0; HourIndex::ROW_BYTES];
        rows.read_exact_at(
            &mut row,
            (slot.start + record) * HourIndex::ROW_BYTES as u64,
        )?;
        let (_, leaf) = HourIndex::decode_row(&row, hour)?;
        // Leaf numbers are local to a Definition. A transition reads named
        // fields through the predecessor's registered reader.
        let (mut state, mut needed) =
            fields.inherited(if minor == route.minor { leaf } else { 0 })?;
        if !needed.is_empty() {
            let collection = Collection::open(node, &route.source()?)?;
            let uuid = uuid::Uuid::from_bytes(id);
            let mut revision = through;
            let mut address = Some((minor, at));
            let mut page_size = 1;
            while revision > 0 && !needed.is_empty() {
                let mut hours = Hours::new();
                for _ in 0..page_size {
                    let Some((minor, at)) = address else {
                        break;
                    };
                    let hour = time.header().origin + (at >> 32) * TIME_HOUR_MS;
                    hours.entry(hour).or_default().push((
                        uuid,
                        revision,
                        at as u32 as usize,
                        minor,
                    ));
                    revision -= 1;
                    if revision == 0 {
                        break;
                    }
                    address = locate(revision)?;
                }
                if hours.is_empty() {
                    return Ok(None);
                }
                let mut latest = BTreeMap::new();
                collection.read(node, time, hours, |_, rev, _, _, _, row| {
                    let payload = row
                        .into_iter()
                        .find(|(k, _)| k == "object")
                        .ok_or("Missing revision payload")?
                        .1;
                    for (k, v) in payload.into_map().map_err(|_| "Invalid object payload")? {
                        let name = k.into_text().map_err(|_| "Invalid object field")?;
                        if needed.contains(&name) {
                            let entry = latest.entry(name).or_insert((0, Data::Null));
                            if rev > entry.0 {
                                *entry = (rev, v);
                            }
                        }
                    }
                    Ok(())
                })?;
                for (name, (_, v)) in latest {
                    needed.remove(&name);
                    state.insert(name, v);
                }
                // The common case needs only the predecessor. Bound read-ahead
                // and memory for long histories with sparsely supplied fields.
                page_size = 16;
            }
        }
        Ok(Some(Data::Map(
            state.into_iter().map(|(k, v)| (k.into(), v)).collect(),
        )))
    }
}
