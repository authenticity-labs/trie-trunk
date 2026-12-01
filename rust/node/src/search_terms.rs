//! Recent demand across the origin. Counts are advisory and never enter published Leaves.
use std::{
    sync::Mutex,
    time::{Duration, Instant},
};

const CAPACITY: usize = 256;
const HALF_LIFE: Duration = Duration::from_secs(24 * 3600);

#[derive(Default)]
pub(crate) struct SearchTerms(Mutex<Table>);

struct Table {
    epoch: Instant,
    counts: data_seeds::statistics::Counts<u64>,
}
impl Default for Table {
    fn default() -> Self {
        Self {
            epoch: Instant::now(),
            counts: Default::default(),
        }
    }
}
impl Table {
    fn age(&mut self, now: Instant) {
        let elapsed = now.duration_since(self.epoch);
        let periods = elapsed.as_secs() / HALF_LIFE.as_secs();
        if periods == 0 {
            return;
        }
        self.epoch += Duration::from_secs(periods * HALF_LIFE.as_secs());
        self.counts.halve(periods.min(64) as u32);
    }
}
impl SearchTerms {
    pub fn record(&self, terms: impl IntoIterator<Item = u64>) {
        if let Ok(mut table) = self.0.lock() {
            table.age(Instant::now());
            for term in terms {
                table.counts.add(term, CAPACITY);
            }
        }
    }
    pub fn ranked(&self) -> Vec<(u64, u64)> {
        let mut table = self.0.lock().unwrap_or_else(|e| e.into_inner());
        table.age(Instant::now());
        let mut rows: Vec<_> = table
            .counts
            .entries()
            .iter()
            .map(|(&k, &v)| (k, v))
            .collect();
        rows.sort_unstable_by_key(|&(key, count)| (std::cmp::Reverse(count), key));
        rows
    }
}

impl crate::Node {
    pub(crate) fn owns_search_branches(
        &self,
        branches: &[u16],
        cache: Option<&str>,
    ) -> crate::Result<bool> {
        let trie = self.trie();
        for &branch in branches {
            let source = trie.route(branch)?.source()?;
            let scope: Vec<_> = source.split('/').map(str::to_owned).collect();
            if cache.is_some_and(|c| scope.first().is_none_or(|s| s != c))
                || self
                    .effective_policy(&scope)?
                    .contains_key("replication.origin")
            {
                return Ok(false);
            }
        }
        Ok(!branches.is_empty())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn heavy_hitters_are_bounded_and_expire_without_another_search() {
        let mut table = Table::default();
        for _ in 0..20 {
            table.counts.add(0, CAPACITY);
        }
        for i in 1..=CAPACITY as u64 {
            table.counts.add(i, CAPACITY);
        }
        assert_eq!(table.counts.entries().len(), 1);
        assert_eq!(table.counts.entries()[&0], 19);
        let first = table.epoch;
        table.age(first + HALF_LIFE);
        assert_eq!(table.counts.entries()[&0], 9);
        table.age(first + HALF_LIFE * 40);
        assert!(table.counts.entries().is_empty());
    }
}
