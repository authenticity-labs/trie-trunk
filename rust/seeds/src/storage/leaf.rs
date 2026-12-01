//! Immutable state paths addressed by the existing two-byte leaf identity.
//! PIL value interpretation stays in Pill Packer; this module owns only paths.
use crate::{Error, HourIndex, SeedDefinition, StorageBinding, error};
use ciborium::Value as Data;
use pil_codec::api::NativeValue;
use std::sync::Arc;

#[derive(Clone, Debug)]
pub struct LeafFileBlock {
    pub start: usize,
    pub count: usize,
    pub local: usize,
    pub length: usize,
}
#[derive(Debug)]
pub struct LeafFileLayout {
    pub nodes_end: usize,
    pub node_count: usize,
    pub blocks: Vec<LeafFileBlock>,
}

#[derive(Clone, PartialEq, Eq)]
pub(super) struct Node {
    parent: u16,
    field: u16,
    bytes: Arc<[u8]>,
}

#[derive(Clone)]
pub struct LeafTrie {
    pub(crate) definition: Arc<SeedDefinition>,
    // Membership is tested for each accessed field. Ordinals are dense within a Definition.
    field_bits: Vec<u64>,
    pub(crate) shapes: super::shape::Shapes,
    pub(crate) frequencies: super::frequency::Frequencies,
    ends: std::collections::HashMap<u16, u16>,
    nulls: std::collections::BTreeMap<(u16, u16), u16>,
    // Identity zero is the empty root, represented without a stored node.
    pub(super) nodes: Vec<Node>,
}

fn mark_field(bits: &mut Vec<u64>, field: u16) {
    let field = usize::from(field);
    let word = field / 64;
    if word >= bits.len() {
        bits.resize(word + 1, 0);
    }
    bits[word] |= 1u64 << (field % 64);
}

impl LeafTrie {
    pub(crate) fn definition_digest(&self) -> &[u8] {
        &self.definition.digest
    }

    pub fn new(definition: Arc<SeedDefinition>) -> Self {
        Self {
            definition,
            nodes: Vec::new(),
            field_bits: Vec::new(),
            shapes: Default::default(),
                frequencies: Default::default(),
            ends: Default::default(),
            nulls: Default::default(),
        }
    }

    pub(crate) fn has_field(&self, field: usize) -> bool {
        self.field_bits.get(field / 64).is_some_and(|word| word & (1u64 << (field % 64)) != 0)
    }
    pub(crate) fn edges(&self) -> impl DoubleEndedIterator<Item = (u16, u16, Arc<[u8]>, u16)> + '_ {
        self.nodes
            .iter()
            .enumerate()
            .filter(|(_, n)| n.field != u16::MAX)
            .map(|(i, n)| (n.parent, n.field, n.bytes.clone(), (i + 1) as u16))
    }
    pub(crate) fn edge(&self, id: u16) -> Option<(u16, u16, Arc<[u8]>)> {
        let n = self.nodes.get(usize::from(id).checked_sub(1)?)?;
        Some((n.parent, n.field, n.bytes.clone()))
    }
    /// An explicit end has no predicate and can never acquire children.
    /// Its parent is the last proven predicate (or the root for an unmatched record).
    pub fn terminal(&self, parent: u16) -> Option<u16> {
        self.ends.get(&parent).copied()
    }
    pub fn is_terminal(&self, id: u16) -> bool {
        id.checked_sub(1)
            .and_then(|i| self.nodes.get(i as usize))
            .is_some_and(|n| n.field == u16::MAX)
    }
    pub(crate) fn ensure_terminals(&mut self, frozen: bool) -> Result<(), Error> {
        if frozen || self.nodes.is_empty() {
            return Ok(());
        }
        for parent in 0..=u16::try_from(self.nodes.len()).map_err(|_| Error::Overflow)? {
            if !self.is_terminal(parent) && self.terminal(parent).is_none() {
                self.append_end(parent)?;
            }
        }
        Ok(())
    }
    pub(crate) fn null_ends(&self, parent: u16) -> impl Iterator<Item = (u16, u16)> + '_ {
        self.nulls
            .range((parent, 0)..=(parent, u16::MAX))
            .map(|(&(_, f), &id)| (f, id))
    }
    pub(crate) fn null_field(&self, leaf: u16) -> Option<u16> {
        let node = self.nodes.get(usize::from(leaf.checked_sub(1)?))?;
        (node.field == u16::MAX)
            .then(|| node.bytes.as_ref().try_into().ok().map(u16::from_le_bytes))
            .flatten()
    }
    pub(crate) fn null_end(&self, parent: u16, field: u16) -> Option<u16> {
        self.nulls.get(&(parent, field)).copied()
    }
    pub(crate) fn ensure_null(&mut self, parent: u16, field: u16) -> Result<(), Error> {
        if self.null_end(parent, field).is_some() {
            return Ok(());
        }
        self.append_null(parent, field)
    }
    fn append_null(&mut self, parent: u16, field: u16) -> Result<(), Error> {
        let id = u16::try_from(self.nodes.len() + 1)
            .map_err(|_| error("state trie address capacity exceeded"))?;
        #[cfg(feature = "registration")]
        let fields = self
            .definition
            .state_fields
            .fields
            .len()
            .max(self.definition.rx.definition().fields().len());
        #[cfg(not(feature = "registration"))]
        let fields = self.definition.rx.definition().fields().len();
        if parent >= id
            || self.is_terminal(parent)
            || usize::from(field) >= fields
            || self.find(parent, field.into())?.is_some()
            || self.nulls.contains_key(&(parent, field))
        {
            return Err(error("invalid null terminal"));
        }
        self.nodes.push(Node {
            parent,
            field: u16::MAX,
            bytes: Arc::from(field.to_le_bytes().as_slice()),
        });
        self.nulls.insert((parent, field), id);
        mark_field(&mut self.field_bits, field);
        Ok(())
    }
    fn append_end(&mut self, parent: u16) -> Result<(), Error> {
        let id = u16::try_from(self.nodes.len() + 1)
            .map_err(|_| error("state trie address capacity exceeded"))?;
        if usize::from(parent) >= usize::from(id)
            || self.is_terminal(parent)
            || self.ends.contains_key(&parent)
        {
            return Err(error("invalid state terminal"));
        }
        self.nodes.push(Node {
            parent,
            field: u16::MAX,
            bytes: Arc::from([]),
        });
        self.ends.insert(parent, id);
        Ok(())
    }
    pub fn len(&self) -> usize {
        self.nodes.len()
    }
    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }
    #[cfg(feature = "registration")]
    pub fn field_ordinal(&self, path: &str) -> Option<usize> {
        self.definition
            .state_fields
            .ordinal(path)
            .or_else(|| self.definition.rx.field_ordinal(path))
    }

    pub fn matches_definition(&self, definition: &Arc<SeedDefinition>) -> bool {
        Arc::ptr_eq(&self.definition, definition) || self.definition.digest == definition.digest
    }

    /// Restore the next registered node. Bytes are direct field values, not
    /// adaptive slices or masks copied from a Pill. Parent-before-child order
    /// gives stable identities and prevents cycles without a separate graph.
    pub fn append(&mut self, parent: u16, field: u16, bytes: Vec<u8>) -> Result<u16, Error> {
        if self.nodes.len() == u16::MAX as usize
            || parent as usize > self.nodes.len()
            || self.is_terminal(parent)
            || field == u16::MAX
        {
            return Err(error("invalid state parent"));
        }
        if self.find(parent, field as usize)?.is_some() {
            return Err(error("state path repeats field"));
        }
        // Structural addressing is checked here. Type validation remains
        // selective in read_field(), or explicit in validate().
        #[cfg(feature = "registration")]
        let field_count = self
            .definition
            .state_fields
            .fields
            .len()
            .max(self.definition.rx.definition().fields().len());
        #[cfg(not(feature = "registration"))]
        let field_count = self.definition.rx.definition().fields().len();
        if field as usize >= field_count {
            return Err(error("state field outside Definition"));
        }
        mark_field(&mut self.field_bits, field);
        self.nodes.push(Node {
            parent,
            field,
            bytes: bytes.into(),
        });
        Ok(self.nodes.len() as u16)
    }

    /// The shared PIL codec reads a batch of nodes in parent-before-child order.
    /// Value edges carry a field and bytes. A terminal carries only its parent,
    /// plus the field ordinal when it represents an explicit null.
    pub fn append_pil(&mut self, first: usize, bytes: &[u8]) -> Result<(), Error> {
        let Data::Array(nodes) = pil_codec::object::decode_value(bytes)? else {
            return Err(error("state batch must be an array"));
        };
        if first == 0 && nodes.is_empty() {
            return Err(error("missing state root"));
        }
        if (first == 0 && !self.nodes.is_empty()) || (first != 0 && first != self.nodes.len() + 1) {
            return Err(error("state batch is not contiguous"));
        }
        let start = self.nodes.len();
        let result = (|| {
            for (i, value) in nodes.into_iter().enumerate() {
                let Data::Map(entries) = value else {
                    return Err(error("invalid state node"));
                };
                let (mut parent, mut field, mut bytes, mut null_field) = (None, None, None, None);
                for (key, value) in entries {
                    match key.as_text() {
                        Some("0") if parent.is_none() => parent = Some(node_uint(value)?),
                        Some("1") if field.is_none() => field = Some(node_uint(value)?),
                        Some("3") if null_field.is_none() => null_field = Some(node_uint(value)?),
                        Some("2") if bytes.is_none() => {
                            let Data::Bytes(raw) = value else {
                                return Err(error("invalid state bytes"));
                            };
                            bytes = Some(raw);
                        }
                        _ => return Err(error("invalid state node property")),
                    }
                }
                if field.is_none() && bytes.is_none() && first + i > 0 {
                    let parent = parent.ok_or_else(|| error("missing terminal parent"))?;
                    if let Some(field) = null_field {
                        self.append_null(parent, field)?;
                    } else {
                        self.append_end(parent)?;
                    }
                    continue;
                }
                if null_field.is_some() {
                    return Err(error("invalid state node"));
                }
                let (Some(parent), Some(field), Some(bytes)) = (parent, field, bytes) else {
                    return Err(error("incomplete state node"));
                };
                if first == 0 && i == 0 {
                    if parent != 0 || field != 0 || !bytes.is_empty() {
                        return Err(error("invalid state root"));
                    }
                } else {
                    self.append(parent, field, bytes)?;
                }
            }
            Ok(())
        })();
        if result.is_err() {
            self.nodes.truncate(start);
            self.nulls.retain(|_, id| usize::from(*id) <= start);
            self.field_bits.clear();
            for field in self.nodes.iter().map(|n| n.field).filter(|&f| f != u16::MAX)
                .chain(self.nulls.keys().map(|&(_, f)| f))
            {
                mark_field(&mut self.field_bits, field);
            }
            self.ends.retain(|_, id| usize::from(*id) <= start);
        }
        result
    }

    pub fn encode_pil(&self, first: usize) -> Result<Vec<u8>, Error> {
        if first > self.nodes.len() + 1 {
            return Err(error("state batch starts beyond trie"));
        }
        let mut nodes = Vec::with_capacity(self.nodes.len() + 1 - first);
        let node = |parent: u16, field: u16, bytes: &[u8]| {
            Data::Map(vec![
                ("0".into(), parent.into()),
                ("1".into(), field.into()),
                ("2".into(), Data::Bytes(bytes.to_vec())),
            ])
        };
        if first == 0 {
            nodes.push(node(0, 0, &[]));
        }
        for n in &self.nodes[first.max(1) - 1..] {
            if n.field == u16::MAX {
                let mut end = vec![("0".into(), n.parent.into())];
                if let Ok(raw) = n.bytes.as_ref().try_into() {
                    end.push(("3".into(), u16::from_le_bytes(raw).into()));
                }
                nodes.push(Data::Map(end));
            } else {
                nodes.push(node(n.parent, n.field, &n.bytes));
            }
        }
        pil_codec::object::encode_value(&Data::Array(nodes))
    }

    fn find(&self, mut leaf: u16, field: usize) -> Result<Option<&Node>, Error> {
        while leaf != 0 {
            let node = self
                .nodes
                .get(leaf as usize - 1)
                .ok_or_else(|| error("unknown state leaf"))?;
            if node.field != u16::MAX && node.field as usize == field {
                return Ok(Some(node));
            }
            leaf = node.parent;
        }
        Ok(None)
    }

    #[cfg(feature="registration")]
    pub(crate) fn raw_state_value(&self, id:u16, field:u16)->Option<&[u8]> {
        self.find(id, usize::from(field)).ok()?.map(|node| node.bytes.as_ref())
    }

    pub(crate) fn covers(&self, leaf: u16, field: usize) -> Result<bool, Error> {
        Ok(self
            .null_field(leaf)
            .is_some_and(|f| usize::from(f) == field)
            || self.find(leaf, field)?.is_some())
    }
    fn read_field<'a>(&'a self, field: usize, bytes: &'a [u8]) -> Result<NativeValue<'a>, Error> {
        #[cfg(feature = "registration")]
        {
            self.definition.state_value(field, bytes)
        }
        #[cfg(not(feature = "registration"))]
        {
            self.definition.rx.read_field(field, bytes)
        }
    }
    pub fn value(&self, leaf: u16, field: usize) -> Result<Option<NativeValue<'_>>, Error> {
        if self
            .null_field(leaf)
            .is_some_and(|f| usize::from(f) == field)
        {
            return Ok(Some(NativeValue::Scalar(pil_codec::Value::Null)));
        }
        self.find(leaf, field)?
            .map(|node| self.read_field(field, &node.bytes))
            .transpose()
    }

    pub fn validate(&self) -> Result<(), Error> {
        for node in &self.nodes {
            if node.field != u16::MAX {
                self.read_field(node.field as usize, &node.bytes)?;
            }
        }
        Ok(())
    }
}

fn node_uint(value: Data) -> Result<u16, Error> {
    value
        .as_integer()
        .and_then(|v| u16::try_from(v).ok())
        .ok_or_else(|| error("invalid state ordinal"))
}

/// One shared trie snapshot and one hour's index; no per-record object cache.
pub struct LeafIndex {
    index: HourIndex,
    trie: Arc<LeafTrie>,
}
impl LeafIndex {
    pub fn new(index: HourIndex, trie: Arc<LeafTrie>) -> Self {
        Self { index, trie }
    }
}
impl StorageBinding for LeafIndex {
    fn check_definition(&self, definition: &Arc<SeedDefinition>) -> Result<(), Error> {
        if !self.trie.matches_definition(definition) {
            return Err(error("leaf root uses a different Definition version"));
        }
        Ok(())
    }

    fn row_count(&self) -> usize {
        self.index.row_count()
    }

    fn value(&self, row: usize, field: usize) -> Result<Option<NativeValue<'_>>, Error> {
        if let Some(value) = self.index.value(row, field)? {
            return Ok(Some(value));
        }
        let (_, leaf) = self.index.time_leaf(row)?;
        self.trie.value(leaf, field)
    }

    fn requires_absent(&self, row: usize, field: usize) -> Result<bool, Error> {
        // Called only after value() found a restored value. Do not traverse
        // the path a second time to establish its source.
        Ok(self.index.value(row, field)?.is_none())
    }
}

#[cfg(feature = "registration")]
impl LeafTrie {
    /// Enumerate only allocated value edges. The address is local to this Definition.
    pub fn visit_object_values(
        &self,
        mut visit: impl FnMut(u16, &str, &str, Option<&str>, ciborium::Value) -> Result<(), Error>,
    ) -> Result<(), Error> {
        for (_, ordinal, bytes, id) in self.edges() {
            let f = &self.definition.state_fields.fields[usize::from(ordinal)];
            let v = self.definition.state_value(ordinal.into(), &bytes)?;
            if let crate::Cell::Value(value) = crate::value::own(v)? {
                let (parent, child) = match f.parent {
                    Some(p) => (
                        self.definition.state_fields.fields[p].name.as_str(),
                        Some(f.name.as_str()),
                    ),
                    None => (f.name.as_str(), None),
                };
                visit(id, &f.path, parent, child, value)?;
            }
        }
        Ok(())
    }
}
