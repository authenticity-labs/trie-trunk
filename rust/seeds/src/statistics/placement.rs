//! Compare complete paths at assessment time. A pair may rank well even when
//! neither field would win a comparison between single-column roots.
use super::{EDGE_BYTES, Field, StateTrie, Statistics};
use serde::Serialize;
use std::collections::BTreeMap;

#[derive(Debug, Default, Serialize)]
pub struct PlacementEstimate {
    pub root_net_bytes: u64,
    pub child_net_bytes: u64,
    pub descendant_net_bytes: u64,
    pub root_rows_lower_bound: u64,
    pub child_rows_lower_bound: u64,
}

#[derive(Default)]
struct Edge {
    rows: u64,
    width: u64,
}
impl Edge {
    fn add(&mut self, rows: u64, width: u64) {
        self.rows += rows;
        self.width = width;
    }
    fn net_bytes(&self) -> u64 {
        if self.rows < 4 {
            return 0;
        }
        ((self.rows - 1) * self.width).saturating_sub(EDGE_BYTES)
    }
}

type Observation<'a> = (&'a str, &'a str, &'a str, u64);

impl Statistics {
    pub(super) fn rank_paths<'a>(
        &self,
        fields: impl IntoIterator<Item = Field<'a>>,
    ) -> (StateTrie, PlacementEstimate) {
        let fields: BTreeMap<_, _> = fields
            .into_iter()
            .filter(|f| matches!(f.kind, "uint" | "int" | "bool" | "tstr"))
            .map(|f| (f.name, f))
            .collect();

        // Each retained joint observation can support either field order.
        // Index the bounded set once so wide Definitions need no field-pair cross product.
        let mut pairs = BTreeMap::<&str, Vec<Observation>>::new();
        for ((a, b), &count) in &self.pairs.values {
            if fields.contains_key(a.0.as_str()) && fields.contains_key(b.0.as_str()) {
                pairs
                    .entry(&a.0)
                    .or_default()
                    .push((&a.1, &b.0, &b.1, count));
                pairs
                    .entry(&b.0)
                    .or_default()
                    .push((&b.1, &a.0, &a.1, count));
            }
        }
        let mut best = (StateTrie::default(), PlacementEstimate::default());
        let mut best_rank = (0, 0);
        for (&name, field) in &fields {
            let Some(column) = self.fields.get(name) else {
                continue;
            };
            let mut roots = BTreeMap::<String, Edge>::new();
            for (raw, &count) in &column.counts.values {
                if let Some((key, width)) = field.value(raw) {
                    roots.entry(key).or_default().add(count, width);
                }
            }
            roots.retain(|_, e| e.net_bytes() > 0);
            if roots.is_empty() {
                continue;
            }
            let mut estimate = PlacementEstimate {
                root_net_bytes: roots.values().map(Edge::net_bytes).sum(),
                root_rows_lower_bound: roots.values().map(|e| e.rows).sum(),
                ..Default::default()
            };
            let mut children = BTreeMap::<&str, BTreeMap<(String, String), Edge>>::new();
            for &(raw, child, v, count) in pairs.get(name).into_iter().flatten() {
                let Some((parent, _)) = field.value(raw) else {
                    continue;
                };
                if !roots.contains_key(&parent) {
                    continue;
                }
                if let Some((value, width)) = fields[child].value(v) {
                    children
                        .entry(child)
                        .or_default()
                        .entry((parent, value))
                        .or_default()
                        .add(count, width);
                }
            }
            let mut selected = None;
            for (child, mut edges) in children {
                edges.retain(|_, e| e.net_bytes() > 0);
                let bytes = edges.values().map(Edge::net_bytes).sum();
                if bytes > estimate.child_net_bytes {
                    estimate.child_net_bytes = bytes;
                    estimate.child_rows_lower_bound = edges.values().map(|e| e.rows).sum();
                    selected = Some((child, edges));
                }
            }
            // Keep the stronger standalone prefix on a tie. BTreeMap order
            // breaks any remaining ties independently of hash iteration.
            let rank = (
                estimate.root_net_bytes + estimate.child_net_bytes,
                estimate.root_net_bytes,
            );
            if rank > best_rank {
                let mut plan = StateTrie {
                    path: vec![name.to_owned()],
                    edges: roots.into_keys().map(|p| (p, Vec::new())).collect(),
                };
                if let Some((child, edges)) = selected {
                    plan.path.push(child.to_owned());
                    for (parent, value) in edges.into_keys() {
                        plan.edges.get_mut(&parent).unwrap().push(value);
                    }
                }
                best = (plan, estimate);
                best_rank = rank;
            }
        }
        best
    }
}

impl Statistics {
    /// Extend the winning prefix while another eligible field pays for its
    /// observed edges. Full joint observations avoid manufacturing combinations
    /// from independent marginals. Their retained counts are lower bounds.
    pub(super) fn extend_path(
        &self,
        fields: &[Field<'_>],
        plan: &mut StateTrie,
        estimate: &mut PlacementEstimate,
    ) {
        if plan.path.is_empty() || self.signatures.values.is_empty() {
            return;
        }
        let fields: BTreeMap<_, _> = fields
            .iter()
            .filter(|f| matches!(f.kind, "uint" | "int" | "bool" | "tstr"))
            .map(|f| (f.name, f))
            .collect();
        let mut groups = BTreeMap::new();
        let mut active = Vec::new();
        for (signature, &count) in &self.signatures.values {
            let values: BTreeMap<_, _> = signature
                .iter()
                .filter_map(|(name, raw)| {
                    Some((name.as_str(), fields.get(name.as_str())?.value(raw)?))
                })
                .collect();
            let mut prefix = Vec::new();
            for field in &plan.path {
                let Some((v, _)) = values.get(field.as_str()) else {
                    break;
                };
                let admitted = if prefix.is_empty() {
                    plan.edges.contains_key(v)
                } else {
                    plan.edges
                        .get(&StateTrie::prefix_key(&prefix))
                        .is_some_and(|kids| kids.contains(v))
                };
                if !admitted {
                    break;
                }
                prefix.push(v.clone());
            }
            if prefix.len() == plan.path.len() {
                let next = groups.len();
                let parent = *groups.entry(prefix).or_insert(next);
                active.push((parent, values, count));
            }
        }
        let mut prefixes = vec![Vec::new(); groups.len()];
        for (prefix, id) in groups {
            prefixes[id] = prefix;
        }
        let mut used: std::collections::BTreeSet<_> = plan.path.iter().cloned().collect();
        let mut nodes: usize = plan.edges.len() + plan.edges.values().map(Vec::len).sum::<usize>();
        loop {
            let mut scores: BTreeMap<&str, BTreeMap<(usize, &str), Edge>> = BTreeMap::new();
            for (parent, values, count) in &active {
                for (&name, (value, width)) in values {
                    if !used.contains(name) {
                        scores
                            .entry(name)
                            .or_default()
                            .entry((*parent, value.as_str()))
                            .or_default()
                            .add(*count, *width);
                    }
                }
            }
            let mut winner = None;
            let mut best = 0;
            for (name, mut edges) in scores {
                edges.retain(|_, e| e.net_bytes() > 0);
                // Reserve room for each value's terminal and a null terminal.
                if (nodes + edges.len() + 1).saturating_mul(3) > usize::from(u16::MAX) {
                    continue;
                }
                let savings = edges.values().map(Edge::net_bytes).sum();
                if savings > best {
                    best = savings;
                    winner = Some((name, edges));
                }
            }
            let Some((name, edges)) = winner else { break };
            if plan.path.len() == 1 {
                estimate.child_net_bytes = best;
                estimate.child_rows_lower_bound = edges.values().map(|edge| edge.rows).sum();
            } else {
                estimate.descendant_net_bytes += best;
            }
            used.insert(name.to_owned());
            plan.path.push(name.to_owned());
            nodes += edges.len();
            let mut next = BTreeMap::new();
            let mut next_prefixes = Vec::new();
            for ((parent, v), _) in edges {
                let mut prefix = prefixes[parent].clone();
                plan.edges
                    .entry(StateTrie::prefix_key(&prefix))
                    .or_default()
                    .push(v.to_owned());
                next.insert((parent, v.to_owned()), next_prefixes.len());
                prefix.push(v.to_owned());
                next_prefixes.push(prefix);
            }
            active.retain_mut(|(parent, values, _)| {
                let Some((v, _)) = values.get(name) else {
                    return false;
                };
                let Some(id) = next.get(&(*parent, v.clone())) else {
                    return false;
                };
                *parent = *id;
                true
            });
            prefixes = next_prefixes;
        }
    }
}
