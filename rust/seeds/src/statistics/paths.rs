//! Adjacency in the measured model. A scalar key names a root value. A JSON
//! array of literals names a longer prefix with measured outgoing edges.
use super::StateTrie;
use crate::{Error, LeafTrie, error};
use std::{
    collections::{BTreeSet, HashMap, VecDeque, hash_map::DefaultHasher},
    hash::{Hash, Hasher},
    sync::Arc,
};

impl StateTrie {
    pub(super) fn prefix_key(prefix: &[String]) -> String {
        if let [root] = prefix {
            return root.clone();
        }
        format!("[{}]", prefix.join(","))
    }

    /// Parent-before-child order. Zero denotes the root of this model, never
    /// a persisted leaf address. Validate that every listed prefix is reachable.
    pub(crate) fn steps(&self) -> Result<Vec<(usize, usize, &str)>, Error> {
        if self.path.is_empty() != self.edges.is_empty() {
            return Err(error("Invalid measured state path"));
        }
        let mut result = Vec::new();
        let mut queue = VecDeque::new();
        for root in self.edges.keys().filter(|k| !k.starts_with('[')) {
            result.push((0, 0, root.as_str()));
            queue.push_back((result.len(), vec![root.clone()]));
        }
        let mut visited = 0;
        while let Some((parent, prefix)) = queue.pop_front() {
            let Some(children) = self.edges.get(&Self::prefix_key(&prefix)) else {
                continue;
            };
            visited += 1;
            let depth = prefix.len();
            if (!children.is_empty() && depth >= self.path.len())
                || children.iter().collect::<BTreeSet<_>>().len() != children.len()
                || result.len().saturating_add(children.len()) > usize::from(u16::MAX)
            {
                return Err(error("Invalid measured state edges"));
            }
            for child in children {
                result.push((parent, depth, child.as_str()));
                if depth + 1 < self.path.len() {
                    let mut next = prefix.clone();
                    next.push(child.clone());
                    queue.push_back((result.len(), next));
                }
            }
        }
        if visited != self.edges.len() || result.last().is_some_and(|s| s.1 + 1 != self.path.len())
        {
            return Err(error("Unreachable measured state prefix"));
        }
        Ok(result)
    }
}

struct Rule {
    parent: usize,
    depth: usize,
    value: Arc<[u8]>,
}

pub(crate) struct Rules(Vec<Rule>);

impl Rules {
    pub(crate) fn compile(
        plan: &StateTrie,
        mut encode: impl FnMut(usize, &str) -> Result<Arc<[u8]>, Error>,
    ) -> Result<Self, Error> {
        plan.steps()?
            .into_iter()
            .map(|(parent, depth, literal)| {
                Ok(Rule {
                    parent,
                    depth,
                    value: encode(depth, literal)?,
                })
            })
            .collect::<Result<Vec<_>, _>>()
            .map(Self)
    }

    /// Map model prefixes to stable physical nodes. Reordered paths with the
    /// same field/value set reuse their old node. Hashes only shortlist IDs;
    /// compare the complete set of predicates before reusing one.
    pub(crate) fn install(
        &self,
        path: &[u16],
        tree: &mut LeafTrie,
        frozen: bool,
        room: &mut usize,
        mut bind: impl FnMut(u16, u16, &Arc<[u8]>, u16) -> Result<(), Error>,
    ) -> Result<(), Error> {
        if path.is_empty() {
            return Ok(());
        }
        type Digest = (usize, u64);
        fn extend((depth, hash): Digest, field: u16, raw: &[u8]) -> Digest {
            let mut h = DefaultHasher::new();
            (field, raw).hash(&mut h);
            (depth + 1, hash ^ h.finish())
        }
        let mut known = HashMap::new();
        let mut signatures = HashMap::from([(0, (0, 0))]);
        let mut candidates: HashMap<Digest, Vec<u16>> = HashMap::new();
        for (parent, field, value, id) in tree.edges() {
            let sig = extend(signatures[&parent], field, &value);
            signatures.insert(id, sig);
            candidates.entry(sig).or_default().push(id);
            known.insert((parent, field, value), id);
        }
        let mut physical = vec![Some(0)];
        let mut null_positions = BTreeSet::from([(0, path[0])]);
        for rule in &self.0 {
            let Some(parent) = physical[rule.parent] else {
                physical.push(None);
                continue;
            };
            let field = path[rule.depth];
            let key = (parent, field, rule.value.clone());
            let sig = extend(signatures[&parent], field, &rule.value);
            let mut found = known.get(&key).copied();
            if found.is_none() {
                found = candidates
                    .get(&sig)
                    .into_iter()
                    .flatten()
                    .copied()
                    .find(|&id| {
                        if tree.raw_state_value(id, field) != Some(rule.value.as_ref()) {
                            return false;
                        }
                        let mut ancestor = parent;
                        while ancestor != 0 {
                            let Some((prior, f, v)) = tree.edge(ancestor) else {
                                return false;
                            };
                            if tree.raw_state_value(id, f) != Some(v.as_ref()) {
                                return false;
                            }
                            ancestor = prior;
                        }
                        true
                    });
            }
            let id = match found {
                Some(id) => id,
                None if frozen => {
                    physical.push(None);
                    continue;
                }
                None => {
                    let cost = rule.value.len() + 256;
                    *room = room.checked_sub(cost).ok_or_else(|| {
                        error("Measured state model exceeds the leaf directory capacity")
                    })?;
                    let id = tree.append(parent, field, rule.value.to_vec())?;
                    signatures.insert(id, sig);
                    candidates.entry(sig).or_default().push(id);
                    known.insert(key, id);
                    id
                }
            };
            physical.push(Some(id));
            bind(parent, field, &rule.value, id)?;
            if let Some(&next) = path.get(rule.depth + 1) {
                null_positions.insert((id, next));
            }
        }
        if !frozen {
            for (parent, field) in null_positions {
                tree.ensure_null(parent, field)?;
            }
        }
        tree.ensure_terminals(frozen)
    }
}
