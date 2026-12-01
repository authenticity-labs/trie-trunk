//! Origin-side evidence for the next state model. Historical imports already
//! have a model of the whole source and do not retrain it one hour at a time.
use super::{Profile, StateTrie, Statistics};
use crate::TIME_HOUR_MS;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

const PERIOD: u64 = 30 * 24 * TIME_HOUR_MS;

#[derive(Default, Serialize, Deserialize)]
pub struct StatePeriods(BTreeMap<u16, Period>);

#[derive(Serialize, Deserialize)]
pub(crate) struct Period {
    start: u64,
    pub(crate) active: StateTrie,
    pub(crate) evidence: Statistics,
}

impl StatePeriods {
    pub(crate) fn evidence(&mut self, branch: u16) -> Option<&mut Statistics> {
        self.0.get_mut(&branch).map(|p| &mut p.evidence)
    }

    pub(crate) fn begin(
        &mut self,
        branch: u16,
        hour: u64,
        initial: &StateTrie,
        evaluate: impl FnOnce(Statistics) -> Profile,
    ) -> &mut Period {
        let period = self.0.entry(branch).or_insert_with(|| Period {
            start: hour,
            active: initial.clone(),
            evidence: Statistics::default(),
        });
        let elapsed = hour.saturating_sub(period.start) / PERIOD;
        if elapsed > 0 {
            let proposal = evaluate(std::mem::take(&mut period.evidence)).state_trie;
            if !proposal.path.is_empty() {
                period.active = proposal;
            }
            period.start += elapsed * PERIOD;
        }
        period
    }
}
