//! Seal-time factoring of a bound Revision<T>. The caller owns the indexes
//! and publishes the mask together with the immutable pack and leaf root.
mod query;
use crate::{Cell, Error, LeafTrie, Object, SeedDefinition, SeedPackSnapshot, error, value};
use ciborium::Value as Data;
use pil_codec::{
    Value,
    api::{NativeValue, Pill, PillView},
};
pub use query::{CandidateRow, ObjectEquality, ProjectedScan};
use std::sync::Arc;

pub struct Projection {
    envelope: Arc<SeedDefinition>,
    object: Arc<SeedDefinition>,
    leaves: Arc<LeafTrie>,
    key: usize,
    mask_bits: usize,
    child_bits: Vec<Option<usize>>,
}

/// Coordinates from the UUID/revision posting and its corresponding time-index row.
pub struct IndexedChange {
    pub object: [u8; 16],
    pub revision: u32,
    pub time: u64,
    pub leaf: u16,
}

impl Projection {
    pub fn new(
        envelope: Arc<SeedDefinition>,
        object: Arc<SeedDefinition>,
        leaves: Arc<LeafTrie>,
    ) -> Result<Self, Error> {
        let key = envelope
            .change_key()
            .and_then(|name| object.rx.field_ordinal(name))
            .ok_or_else(|| error("expected a bound object revision"))?;
        if envelope.digest() != object.digest() || !leaves.matches_definition(&object) {
            return Err(error(
                "revision and leaf root require the same object Definition",
            ));
        }
        let roots = object.rx.definition().fields().len();
        // Virtual ordinals identify fields in the Definition. Only promoted
        // children consume a bit per revision. Assign in immutable leaf append
        // order so a later assessment can append bits without moving any.
        let mut child_bits = vec![None; object.state_fields.fields.len().saturating_sub(roots)];
        let mut mask_bits = roots;
        for (_, field, _, _) in leaves.edges() {
            if let Some(child) = usize::from(field).checked_sub(roots) {
                let slot = child_bits
                    .get_mut(child)
                    .ok_or_else(|| error("unknown child state field"))?;
                if slot.is_none() {
                    *slot = Some(mask_bits);
                    mask_bits += 1;
                }
            }
        }
        Ok(Self {
            envelope,
            object,
            leaves,
            key,
            mask_bits,
            child_bits,
        })
    }

    pub(crate) fn leaves(&self) -> &LeafTrie { &self.leaves }

    pub fn mask_bytes(&self) -> usize {
        self.mask_bits.div_ceil(8)
    }

    fn leaf_value(&self, leaf: u16, field: usize) -> Result<Option<Data>, Error> {
        match self
            .leaves
            .value(leaf, field)?
            .map(value::own)
            .transpose()?
        {
            Some(Cell::Value(v)) => Ok(Some(v)),
            _ => Ok(None),
        }
    }

    /// The leaf is selected at seal. Only explicitly supplied values equal to
    /// its typed values may be dropped. Nulls and differing values stay local.
    pub fn factor<'a>(
        &'a self,
        row: &'a PillView<'_>,
        leaf: u16,
    ) -> Result<(Pill<'a>, Vec<u8>), Error> {
        if row.prescription().source_identity() != self.envelope.rx.source_identity()
            || usize::from(leaf) > self.leaves.len()
        {
            return Err(error("row or leaf outside projection scope"));
        }
        let revision = self.envelope.submitted_revision(row)?;
        let mut mask = vec![0; self.mask_bytes()];
        let mut residual = Vec::new();
        for (key, v) in revision.fields {
            let i = key
                .as_text()
                .and_then(|n| self.object.rx.field_ordinal(n))
                .ok_or_else(|| error("unknown object field"))?;
            mask[i / 8] |= 1 << (i % 8);
            if i == self.key {
                continue;
            }
            // Placement currently models categorical scalars. Comparing only
            // those also preserves floating-point bit patterns inside composites.
            if let Data::Map(entries) = v {
                let children = self.object.state_fields.children(i);
                if children.is_empty()
                    || self.mask_bits == self.object.rx.definition().fields().len()
                {
                    residual.push((key, Data::Map(entries)));
                    continue;
                }
                let mut referenced = false;
                let mut local = Vec::new();
                for (name, val) in entries {
                    let field = children.clone().find(|&j| {
                        name.as_text() == Some(&self.object.state_fields.fields[j].name)
                    });
                    if let Some(j) = field
                        && let Some(bit) =
                            self.child_bits[j - self.object.rx.definition().fields().len()]
                        && !val.is_null()
                        && self.leaf_value(leaf, j)?.as_ref() == Some(&val)
                    {
                        referenced = true;
                        mask[bit / 8] |= 1 << (bit % 8);
                        continue;
                    }
                    local.push((name, val));
                }
                // A reference already establishes that its parent was a map.
                if !local.is_empty() || !referenced {
                    residual.push((key, Data::Map(local)));
                }
                continue;
            }
            let categorical = matches!(v, Data::Integer(_) | Data::Bool(_) | Data::Text(_));
            if !categorical || self.leaf_value(leaf, i)?.as_ref() != Some(&v) {
                residual.push((key, v));
            }
        }
        let mut compact = self.envelope.rx.dispense();
        compact.set_byte_string("event_id", revision.event)?;
        if !residual.is_empty() {
            compact.set_object(super::PAYLOAD, residual)?;
        }
        compact.cap()?;
        Ok((compact, mask))
    }

    /// A leaf snapshot can grow after this PAC sealed. Take the row stride
    /// from the PAC's own mask column, independent of the current placement.
    pub fn read_indexed(
        &self,
        pack: &SeedPackSnapshot,
        ordinal: usize,
        index: IndexedChange,
    ) -> Result<Object, Error> {
        let masks = pack
            .headers()
            .get("seed.presence")
            .ok_or_else(|| error("missing revision masks"))?;
        if ordinal >= pack.len() || masks.len() % pack.len() != 0 {
            return Err(error("invalid revision masks"));
        }
        let width = masks.len() / pack.len();
        let mask = &masks[ordinal * width..(ordinal + 1) * width];
        let used = width.min(self.mask_bytes());
        if mask[used..].iter().any(|b| *b != 0) {
            return Err(error("invalid revision mask padding"));
        }
        self.read(pack, ordinal, index, &mask[..used])
    }

    /// Both indexed history and bulk traversal present the same logical revision.
    pub fn read(
        &self,
        pack: &SeedPackSnapshot,
        ordinal: usize,
        index: IndexedChange,
        mask: &[u8],
    ) -> Result<Object, Error> {
        let definition = pack.definition_at(ordinal)?;
        let top = self.object.rx.definition().fields().len();
        let n = self.mask_bits.min(mask.len().saturating_mul(8));
        if definition.digest() != self.envelope.digest()
            || definition.change_key() != self.envelope.change_key()
            || mask.len() < top.div_ceil(8)
            || mask.len() > self.mask_bytes()
            || mask[self.key / 8] & (1 << (self.key % 8)) == 0
            || (n % 8 != 0 && mask[mask.len() - 1] >> (n % 8) != 0)
            || usize::from(index.leaf) > self.leaves.len()
            || index.time >= 1 << 48
            || index.revision == 0
        {
            return Err(error("invalid indexed revision metadata"));
        }

        let mut reader = pack.pack.reader();
        let row = reader.get(ordinal)?;
        if row.is_present(0)? || row.is_present(2)? {
            return Err(error("revision shadows indexed metadata"));
        }
        let identity = definition
            .identity
            .ok_or_else(|| error("missing event identity plan"))?;
        let event = identity.read(|field| {
            if field == identity.id {
                row.native_value(field)
            } else {
                Ok(NativeValue::Scalar(Value::U64(index.time)))
            }
        })?;
        let NativeValue::Scalar(Value::Uuid(event)) = event else {
            return Err(error("missing stored event ID"));
        };
        let mut local = match row.native_value(3)? {
            NativeValue::Scalar(Value::Absent) => Vec::new(),
            NativeValue::Composite(Data::Map(fields)) => fields,
            _ => return Err(error("invalid residual object")),
        }
        .into_iter()
        .peekable();
        let mut fields = Vec::new();
        for (i, field) in self.object.rx.definition().fields().iter().enumerate() {
            let children = self.object.state_fields.children(i);
            let has_reference = |j: usize| {
                self.child_bits[j - top]
                    .is_some_and(|bit| bit < n && mask[bit / 8] & (1 << (bit % 8)) != 0)
            };
            let referenced = children.clone().any(has_reference);
            if mask[i / 8] & (1 << (i % 8)) == 0 {
                if referenced {
                    return Err(error("child state requires a supplied parent"));
                }
                continue;
            }
            let v = if i == self.key {
                Data::Bytes(index.object.to_vec())
            } else if local
                .peek()
                .is_some_and(|(key, _)| key.as_text() == Some(&field.name))
            {
                local.next().unwrap().1
            } else if referenced {
                Data::Map(Vec::new())
            } else {
                self.leaf_value(index.leaf, i)?
                    .ok_or_else(|| error("indexed field has no stored value"))?
            };
            let v = if referenced {
                let Data::Map(entries) = v else {
                    return Err(error("child state requires a supplied record"));
                };
                let mut residual = entries.into_iter().peekable();
                let mut restored = Vec::new();
                for j in children {
                    let name = &self.object.state_fields.fields[j].name;
                    if has_reference(j) {
                        let value = self
                            .leaf_value(index.leaf, j)?
                            .ok_or_else(|| error("missing child state"))?;
                        restored.push((Data::Text(name.clone()), value));
                    } else if residual
                        .peek()
                        .is_some_and(|(k, _)| k.as_text() == Some(name))
                    {
                        restored.push(residual.next().unwrap());
                    }
                }
                if residual.next().is_some() {
                    return Err(error("unexpected residual child"));
                }
                Data::Map(restored)
            } else {
                v
            };
            fields.push((Data::Text(field.name.clone()), v));
        }
        if local.next().is_some() {
            return Err(error("residual object conflicts with its presence mask"));
        }
        Ok(vec![
            ("time".into(), index.time.into()),
            ("event_id".into(), Data::Bytes(event.to_vec())),
            ("revision_id".into(), index.revision.into()),
            (super::PAYLOAD.into(), Data::Map(fields)),
        ])
    }
}
