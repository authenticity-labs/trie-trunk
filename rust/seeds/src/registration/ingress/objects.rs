//! Object placement is assessed in UUID/revision order and written in time order.
use super::{Hour, OwnedIngress, Packs, SealState, publication::Publication};
use crate::{
    Error, SeedPack, error,
    registration::{Leaves, revision::projection::Projection},
    statistics::object::{ObjectDepth, ObjectPlacement, ObjectStatistics, PriorFields},
};
use ciborium::Value as Data;
use pil_codec::api::Pill;
use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};

pub(super) struct ObjectHour {
    projections: HashMap<u16, Projection>,
    rows: Vec<(u16, [u8; 16], u32)>,
    stride: usize,
    pub(super) masks: Vec<u8>,
    keys: Vec<u8>,
}

impl ObjectHour {
    pub(super) fn store(
        &mut self,
        scope: &Packs,
        i: usize,
        branch: u16,
        pill: Pill<'_>,
        out: &mut SeedPack<'_>,
    ) -> Result<u16, Error> {
        let (leaf, id, revision) = self.rows[i];
        let bytes = pill.bytes()?;
        let mut decoder = scope.definition(branch)?.prescription().decoder();
        let row = decoder.read(&bytes)?;
        let (physical, mask) = self.projections[&branch].factor(&row, leaf)?;
        out.load(physical)?;
        let end = self.masks.len() + self.stride;
        self.masks.extend_from_slice(&mask);
        self.masks.resize(end, 0);
        self.keys.extend_from_slice(&id);
        self.keys.extend_from_slice(&revision.to_le_bytes());
        Ok(leaf)
    }
}

// Submitted members replace the corresponding top-level member, matching the
// current-object index. Omitted members survive only across a known revision chain.
fn visit_states(
    hour: &Hour<'_>,
    scope: &Packs,
    order: &[([u8; 16], u32, u16, usize)],
    prior: &mut impl FnMut([u8; 16], u32, u16, &[(Data, Data)]) -> Result<Option<Data>, Error>,
    mut visit: impl FnMut(usize, u16, [u8; 16], u32, bool, &Data) -> Result<(), Error>,
) -> Result<(), Error> {
    // A run can cross Definition minors (including rollback) inside one PAC.
    // Only remember which values came from this run when a different root is
    // present. Those changes take precedence over the preceding sealed state.
    let multiple_roots = order.windows(2).any(|rows| rows[0].2 != rows[1].2);
    let mut submitted = std::collections::BTreeSet::new();
    let mut last = None;
    let mut predecessor = 0;
    let mut state = Data::Map(Vec::new());
    let mut complete = false;
    for &(uuid, revision, branch, i) in order {
        let definition = scope.definition(branch)?;
        let pill = hour.pack.get(i)?;
        let bytes = pill.bytes()?;
        let mut decoder = definition.prescription().decoder();
        let row = decoder.read(&bytes)?;
        let change = definition.submitted_revision(&row)?;
        let contiguous = last.is_some_and(|(id, rev, _)| (id, rev) == (uuid, revision - 1));
        let switched = contiguous && last.is_some_and(|(_, _, previous)| previous != branch);
        if !contiguous {
            predecessor = revision - 1;
            submitted.clear();
            state = Data::Map(Vec::new());
        } else if switched && predecessor > 0 {
            state
                .as_map_mut()
                .unwrap()
                .retain(|(key, _)| key.as_text().is_some_and(|k| submitted.contains(k)));
        }
        let fields = state
            .as_map_mut()
            .ok_or_else(|| error("Invalid projected object"))?;
        for (key, value) in change.fields {
            if multiple_roots && predecessor > 0 {
                submitted.insert(
                    key.as_text()
                        .ok_or_else(|| error("Invalid object field"))?
                        .to_owned(),
                );
            }
            if let Some((_, old)) = fields.iter_mut().find(|(k, _)| *k == key) {
                *old = value;
            } else {
                fields.push((key, value));
            }
        }
        if !contiguous || switched {
            complete = predecessor == 0;
            if predecessor > 0
                && let Some(base) = prior(uuid, predecessor, branch, fields)?
            {
                for (key, value) in base.into_map().map_err(|_| error("Invalid prior state"))? {
                    if !fields.iter().any(|(k, _)| *k == key) {
                        fields.push((key, value));
                    }
                }
                complete = true;
            }
        }
        visit(i, branch, uuid, revision, complete, &state)?;
        last = Some((uuid, revision, branch));
    }
    Ok(())
}

impl OwnedIngress {
    pub fn publish_objects(
        &mut self,
        hour: u64,
        now: u64,
        time: &[u8],
        footer: &[u8],
        length: u64,
        leaves: &Leaves<'_>,
        bytes: &[u8],
        mut periods: Option<&mut crate::statistics::StatePeriods>,
        mut prior: impl FnMut([u8; 16], u32, u16, PriorFields<'_>) -> Result<Option<Data>, Error>,
    ) -> Result<(Publication, Option<Vec<u8>>), Error> {
        self.healthy()?;
        let state = self
            .live
            .hours
            .get(&hour)
            .ok_or_else(|| error("unknown object hour"))?;
        let mut writer = leaves.resume(bytes)?;
        let directory = leaves.directory(bytes)?;
        let registry = leaves.trunk.trie.definitions().map_err(error)?;
        let sample = |branch| {
            registry
                .resources()
                .iter()
                .find(|r| r.branch == branch)
                .and_then(|resource| resource.binding.get("state_trie"))
        };
        let mut stats = BTreeMap::new();
        let mut order = Vec::with_capacity(state.rows.len());
        for (i, &(_, branch)) in state.rows.iter().enumerate() {
            let envelope = self.scope.definition(branch)?;
            if envelope.change_key().is_none() {
                // Declared revisions have their own physical layout.
                if state.rows.iter().any(|&(_, id)| sample(id).is_some()) {
                    return Err(error(
                        "Declared revisions cannot publish a sampled object projection",
                    ));
                }
                let sealed = self.seal(hour, now)?;
                return Ok((
                    Publication::prepare(&sealed, time, footer, length, None)?,
                    None,
                ));
            }
            let object = writer.definition(branch)?;
            stats
                .entry((object.version(), branch))
                .or_insert_with(|| ObjectStatistics::new(object, ObjectDepth::OneChild));
            let key = envelope.inspect_revision(&state.pack.get(i)?.bytes()?)?;
            order.push((key.0, key.1, branch, i));
        }
        order.sort_unstable();
        let mut plans = HashMap::new();
        for (&(_, branch), layout) in &stats {
            let initial = sample(branch)
                .cloned()
                .map(serde_json::from_value)
                .transpose()
                .map_err(|e| error(e.to_string()))?
                .unwrap_or_default();
            let active = match periods.as_deref_mut() {
                Some(periods) => periods
                    .begin(branch, hour, &initial, |s| layout.profile(s))
                    .active
                    .clone(),
                None => initial,
            };
            plans.insert(branch, active);
        }
        let mut models = HashMap::new();
        let mut projections = HashMap::new();
        let mut updated = false;
        let mut any = false;
        for &(_, branch) in stats.keys() {
            let object = writer.definition(branch)?;
            let old = directory
                .roots
                .iter()
                .find(|r| r.definition == object.digest());
            let mut tree = writer.nodes(branch)?;
            let initial = tree.len();
            let sampled = sample(branch);
            let mut plan = plans
                .remove(&branch)
                .ok_or_else(|| error("Missing object state plan"))?;
            if let Some(root) = old
                && (plan.path.is_empty() || root.frozen)
                && !root.statistics.is_null()
            {
                plan = root
                    .statistics
                    .deserialized()
                    .map_err(|e| error(e.to_string()))?;
            }
            // A rollback can use previously allocated identities but cannot extend a frozen root.
            let frozen = old.is_some_and(|r| r.frozen)
                || (old.is_none()
                    && directory.roots.last().is_some_and(|r| {
                        writer
                            .definitions
                            .values()
                            .any(|d| d.digest() == r.definition && d.version() > object.version())
                    }));
            let placement = ObjectPlacement::from_plan(object.clone(), &plan, &mut tree, !frozen)?;
            if sampled.is_some() && tree.is_empty() {
                return Err(error("Sampled object state trie has no persisted nodes"));
            }
            if tree.len() > initial
                || (!frozen
                    && !plan.path.is_empty()
                    && old.is_some_and(|r| {
                        Data::serialized(&plan).ok().as_ref() != Some(&r.statistics)
                    }))
            {
                writer.register(branch)?;
                writer.append(&tree)?;
                writer.statistics(
                    branch,
                    Data::serialized(&plan).map_err(|e| error(e.to_string()))?,
                )?;
                updated = true;
            }
            any |= !tree.is_empty();
            models.insert(branch, placement);
            projections.insert(
                branch,
                Projection::new(
                    self.scope.definition(branch)?.clone(),
                    object,
                    Arc::new(tree),
                )?,
            );
        }
        let mut rows = vec![(0, [0; 16], 0); if any { order.len() } else { 0 }];
        if any || periods.is_some() {
            let learn = periods.is_some();
            let mut inherited = |id, revision, branch, change: &[(Data, Data)]| {
                let layout = &stats[&(self.scope.definition(branch)?.version(), branch)];
                let fields = if learn {
                    &layout.eligible
                } else {
                    &models[&branch].path
                };
                prior(
                    id,
                    revision,
                    branch,
                    PriorFields {
                        tree: projections[&branch].leaves(),
                        fields,
                        change,
                    },
                )
            };
            visit_states(
                state,
                &self.scope,
                &order,
                &mut inherited,
                |i, branch, uuid, revision, complete, object| {
                    if complete && let Some(periods) = periods.as_deref_mut() {
                        let evidence = periods
                            .evidence(branch)
                            .ok_or_else(|| error("Missing object observation period"))?;
                        stats[&(self.scope.definition(branch)?.version(), branch)]
                            .observe_into(evidence, object)?;
                    }
                    if any {
                        rows[i] = (models[&branch].leaf(object)?, uuid, revision);
                    }
                    Ok(())
                },
            )?;
        }
        let mut frequencies: BTreeMap<u16, BTreeMap<u16, u32>> = BTreeMap::new();
        for ((leaf, _, _), &(_, branch)) in rows.iter().zip(&state.rows) {
            if *leaf != 0 {
                *frequencies
                    .entry(branch)
                    .or_default()
                    .entry(*leaf)
                    .or_default() += 1;
            }
        }
        for (branch, counts) in frequencies {
            updated |= writer.frequencies(branch, hour, counts)?;
        }
        let update = if updated {
            Some(writer.publish()?)
        } else {
            None
        };
        if update.as_ref().is_some_and(|v| v.len() > 16 << 20) {
            return Err(error(
                "Measured object state model exceeds the leaf directory capacity",
            ));
        }
        if !any {
            let sealed = self.seal(hour, now)?;
            return Ok((
                Publication::prepare(&sealed, time, footer, length, None)?,
                None,
            ));
        }
        let stride = projections
            .values()
            .map(Projection::mask_bytes)
            .max()
            .unwrap_or(0);
        let mut compact = ObjectHour {
            projections,
            rows,
            stride,
            masks: Vec::with_capacity(stride.checked_mul(order.len()).ok_or(Error::Overflow)?),
            keys: Vec::with_capacity(20 * order.len()),
        };
        let (pack, index, count) = self.live.seal_using(
            hour,
            now,
            Some(SealState::Objects(&mut compact)),
            |mut pack| {
                pack.seal()?;
                let mut bytes = pack.into_bytes()?;
                crate::integrity::stamp(&mut bytes)?;
                Ok(bytes)
            },
        )?;
        let mut publication = Publication::prepare(
            &super::SealedHour {
                hour,
                pack,
                index,
                count,
            },
            time,
            footer,
            length,
            None,
        )?;
        publication.object_keys = compact.keys;
        Ok((publication, update))
    }
}
