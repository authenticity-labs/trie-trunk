//! Bounded evidence for state placement. Every row contributes; only the
//! numbers of retained values, pairs, and complete repeated-value signatures are bounded.
pub mod object;
mod placement;
mod paths;
pub(crate) use paths::Rules;
mod period;
pub use period::StatePeriods;
mod registered;
pub use placement::PlacementEstimate;
mod source;
pub use registered::Layout as EventLayout;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::hash::Hash;

const VALUES: usize = 32;
const PAIRS: usize = 512;
const SIGNATURES: usize = 512;
const VALUE_BYTES: usize = 128;
const EDGE_BYTES: u64 = 256;

#[derive(Default, Serialize, Deserialize)]
pub struct Counts<K: Eq + Hash> {
    values: HashMap<K, u64>,
    reductions: u64,
}
impl<K: Eq + Hash> Counts<K> {
    pub fn entries(&self) -> &HashMap<K, u64> { &self.values }
    /// Decay the measured lower bounds and their error bound by the same factor.
    pub fn halve(&mut self, periods: u32) {
        self.values.retain(|_, count| {
            *count = count.checked_shr(periods).unwrap_or(0);
            *count != 0
        });
        self.reductions = if periods >= 64 { u64::from(self.reductions != 0) } else { self.reductions.div_ceil(1u64 << periods) };
    }
    pub fn add(&mut self, key: K, maximum: usize) {
        if let Some(n) = self.values.get_mut(&key) {
            *n = n.saturating_add(1);
        } else if self.values.len() < maximum {
            self.values.insert(key, 1);
        } else {
            self.values.retain(|_, n| {
                *n -= 1;
                *n != 0
            });
            self.reductions = self.reductions.saturating_add(1);
        }
    }
}

#[derive(Default, Serialize, Deserialize)]
struct Column {
    present: u64,
    null: u64,
    omitted_values: u64,
    #[serde(default)]
    text_shapes: BTreeMap<u8, u64>,
    #[serde(default)]
    long_text_keys: std::collections::BTreeSet<u64>,
    counts: Counts<String>,
}
#[derive(Default, Serialize, Deserialize)]
pub struct Statistics {
    records: u64,
    fields: BTreeMap<String, Column>,
    #[serde(default)]
    signatures: Counts<Vec<(String, String)>>,
    pairs: Counts<((String, String), (String, String))>,
}
#[derive(Debug, Serialize)]
pub struct Evidence {
    pub absent: u64,
    pub null: u64,
    pub valued: u64,
    pub distinct_lower_bound: usize,
    pub distinct_exact: bool,
    pub untracked_values: u64,
    /// Each retained count is between its reported value and that value plus count_error.
    pub counts: BTreeMap<String, u64>,
    pub count_error: u64,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub text_shapes: BTreeMap<u8, u64>,
}
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct StateTrie {
    pub path: Vec<String>,
    /// Measured outgoing values keyed by their complete prefix (see paths.rs).
    pub edges: BTreeMap<String, Vec<String>>,
}
#[derive(Debug, Serialize)]
pub struct Profile {
    pub records: u64,
    pub fields: BTreeMap<String, Evidence>,
    pub state_trie: StateTrie,
    pub shape_fields: Vec<String>,
    pub placement_estimate: PlacementEstimate,
}
pub struct Field<'a> {
    pub name: &'a str,
    pub kind: &'a str,
    pub categorical: bool,
}
fn text_literal(value: &str) -> Option<String> {
    (value.len() <= VALUE_BYTES)
        .then(|| serde_json::to_string(value).expect("strings are valid JSON"))
}
impl Statistics {
    fn observe_text_shape(&mut self, name: &str, text: &str) {
        let code = crate::storage::shape::attribute(text);
        let column = self.fields.entry(name.into()).or_default();
        *column.text_shapes.entry(code).or_default() += 1;
        // The frequency counter omits long literals. Keep just enough fingerprints
        // to distinguish a repeated long value from a high-cardinality field.
        if text.len() > VALUE_BYTES && column.long_text_keys.len() <= VALUES {
            column.long_text_keys.insert(xxhash_rust::xxh3::xxh3_64(text.as_bytes()));
        }
    }
    fn observe_cell(
        &mut self,
        name: &str,
        null: bool,
        value: Option<String>,
        candidates: &mut Vec<(String, String)>,
    ) {
        let col = self.fields.entry(name.to_owned()).or_default();
        col.present += 1;
        if null {
            col.null += 1;
            return;
        }
        let Some(value) = value else {
            col.omitted_values += 1;
            return;
        };
        col.counts.add(value.clone(), VALUES);
        // Joint counts are lower bounds. Shortlist repeated values only,
        // so unique IDs do not crowd out useful pairs on wide records.
        if col.counts.values.get(&value).is_some_and(|n| *n >= 2) {
            candidates.push((name.to_owned(), value));
        }
    }
    fn end_record(&mut self, mut candidates: Vec<(String, String)>) {
        self.records += 1;
        candidates.sort_unstable();
        for (i, a) in candidates.iter().enumerate() {
            for b in &candidates[i + 1..] {
                self.pairs.add((a.clone(), b.clone()), PAIRS);
            }
        }
        if candidates.len() >= 3 {
            self.signatures.add(candidates, SIGNATURES);
        }
    }
    fn placement(&self, fields: &[Field<'_>]) -> (StateTrie, PlacementEstimate) {
        let (mut state_trie, mut placement_estimate) = self.rank_paths(fields.iter().map(|f| Field { ..*f }));
        // A short sample can establish a repeated value before factoring pays for
        // its serialized edge. Keep the cost estimate honest in that case.
        if state_trie.path.is_empty() {
            let mut best = (0, std::cmp::Reverse(usize::MAX), 0);
            for field in fields {
                let Some(column) = self.fields.get(field.name) else { continue };
                if column.counts.reductions != 0 {
                    continue;
                }
                let mut edges = BTreeMap::new();
                let mut covered = 0;
                let mut repeated_bytes = 0;
                for (raw, &count) in &column.counts.values {
                    if count > 1 && let Some((value, width)) = field.value(raw) {
                        edges.insert(value, Vec::new());
                        covered += count;
                        repeated_bytes += (count - 1) * width;
                    }
                }
                let rank = (covered, std::cmp::Reverse(edges.len()), repeated_bytes);
                if covered > 0 && rank > best {
                    best = rank;
                    state_trie = StateTrie { path: vec![field.name.to_owned()], edges };
                    placement_estimate.root_rows_lower_bound = covered;
                }
            }
        }
        // Once an enum is selected as the root, keep every observed category
        // when its histogram is exact. A rare valid value still classifies a row.
        if let Some(root) = fields.iter().find(|f| {
            f.categorical && state_trie.path.first().is_some_and(|name| name == f.name)
        }) {
            let column = &self.fields[root.name];
            if column.counts.reductions == 0 && column.omitted_values == 0 {
                let mut categories = BTreeMap::<String, u64>::new();
                for (raw, count) in &column.counts.values {
                    if let Some((key, _)) = root.value(raw) {
                        *categories.entry(key).or_default() += count;
                    }
                }
                // Field::value estimates one byte per categorical value.
                let coverage = categories.values().sum::<u64>();
                let cost = categories.len() as u64 * (EDGE_BYTES + 1);
                placement_estimate.root_rows_lower_bound = coverage;
                placement_estimate.root_net_bytes = coverage.saturating_sub(cost);
                for key in categories.into_keys() {
                    state_trie.edges.entry(key).or_default();
                }
            }
        }
        self.extend_path(fields, &mut state_trie, &mut placement_estimate);
        (state_trie, placement_estimate)
    }
    pub fn finish<'a>(mut self, fields: impl IntoIterator<Item = Field<'a>>) -> Profile {
        let fields: Vec<_> = fields.into_iter().collect();
        for f in &fields {
            self.fields.entry(f.name.to_owned()).or_default();
        }
        let (state_trie, placement_estimate) = self.placement(&fields);
        let shape_fields = fields.iter().map(|field| field.name.to_owned()).collect();
        let evidence = self
            .fields
            .into_iter()
            .map(|(name, c)| {
                let exact = c.counts.reductions == 0 && c.omitted_values == 0;
                let distinct = if c.counts.reductions > 0 {
                    VALUES + 1
                } else {
                    c.counts.values.len()
                };
                (
                    name,
                    Evidence {
                        absent: self.records - c.present,
                        null: c.null,
                        valued: c.present - c.null,
                        distinct_lower_bound: distinct.max(c.counts.values.len() + c.long_text_keys.len()).max(usize::from(c.present > c.null)),
                        distinct_exact: exact,
                        untracked_values: c.omitted_values,
                        counts: c.counts.values.into_iter().collect(),
                        count_error: c.counts.reductions,
                        text_shapes: c.text_shapes,
                    },
                )
            })
            .collect();
        Profile {
            records: self.records,
            fields: evidence,
            shape_fields,
            state_trie,
            placement_estimate,
        }
    }
}
impl Field<'_> {
    fn value(&self, literal: &str) -> Option<(String, u64)> {
        let text = if literal.starts_with('"') {
            serde_json::from_str::<String>(literal).ok()?
        } else {
            literal.into()
        };
        let key = match self.kind {
            "tstr" if literal.starts_with('"') => literal.into(),
            "uint" => text.parse::<u128>().ok()?.to_string(),
            "int" => text.parse::<i128>().ok()?.to_string(),
            "bool" => text.parse::<bool>().ok()?.to_string(),
            _ => return None,
        };
        let bytes = if self.kind == "tstr" && !self.categorical {
            text.len() as u64
        } else {
            1
        };
        Some((key, bytes))
    }
}
