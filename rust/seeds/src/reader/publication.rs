//! A validated file and its compiled index bindings, shared by all selections
//! of the same immutable publication. Query bounds and result rows stay local.
use super::{IndexSelection, Metadata, Reader, Selection, Storage, index::Indexes};
use crate::{Error, MemoryBudget, error, registration::Packs};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};

pub struct PublishedReader {
    template: Reader,
    headers: Arc<Mutex<Headers>>,
}

#[derive(Default)]
pub(super) struct Headers {
    entries: VecDeque<(u64, Arc<Metadata>)>,
    bytes: usize,
}

impl Headers {
    pub(super) fn get(&mut self, hour: u64) -> Option<Arc<Metadata>> {
        let at = self.entries.iter().position(|(key, _)| *key == hour)?;
        let entry = self.entries.remove(at)?;
        let metadata = entry.1.clone();
        self.entries.push_front(entry);
        Some(metadata)
    }

    pub(super) fn insert(&mut self, hour: u64, header: Arc<Metadata>, limit: usize) {
        let bytes = header.retained_bytes();
        if bytes > limit || self.entries.iter().any(|(key, _)| *key == hour) {
            return;
        }
        while self.entries.len() >= 64 || self.bytes > limit - bytes {
            let (_, old) = self.entries.pop_back().expect("nonempty header cache");
            self.bytes -= old.retained_bytes();
        }
        self.entries.push_front((hour, header));
        self.bytes += bytes;
    }
}

impl PublishedReader {
    pub fn new(
        scope: &Packs,
        storage: Arc<dyn Storage>,
        file: u64,
        length: u64,
        maximum: usize,
        budget: MemoryBudget,
        index: IndexSelection,
    ) -> Result<Self, Error> {
        let mut template = scope.reader(
            storage,
            Selection {
                file,
                length,
                addresses: Vec::new(),
            },
            maximum,
            budget,
        )?;
        template.index(index)?;
        Ok(Self {
            template,
            headers: Default::default(),
        })
    }

    pub fn time(&self) -> &Arc<crate::TimeTrie> {
        &self
            .template
            .0
            .index
            .as_ref()
            .expect("validated index")
            .selection
            .time
    }

    /// Derive both coordinates from the same Time leaf. Callers cannot reuse a
    /// cached header with an address from another hour, file or registration.
    pub fn range(&self, from: u64, to: u64) -> Result<Option<Reader>, Error> {
        if from >= to {
            return Err(error("invalid publication time range"));
        }
        let src = &self.template.0;
        let index = src.index.as_ref().expect("validated index");
        let mut selection = index.selection.clone();
        let mut addresses = Vec::new();
        for leaf in selection.time.range(from, to)? {
            let leaf = leaf?;
            if leaf.count == 0 {
                continue;
            }
            if leaf.end <= leaf.start {
                return Err(error("Event queries require the registered hour index"));
            }
            selection.hours.push(leaf.hour);
            addresses.push(match selection.space {
                super::AddressSpace::Packs => leaf.packs,
                super::AddressSpace::Beds => leaf.beds,
            });
        }
        if addresses.is_empty() {
            return Ok(None);
        }
        let mut reader = src.scope.reader(
            src.storage.clone(),
            Selection {
                file: src.selection.file,
                length: src.selection.length,
                addresses,
            },
            src.maximum,
            src.budget.clone(),
        )?;
        let state = Arc::get_mut(&mut reader.0).expect("new reader");
        state.index = Some(Indexes {
            selection,
            plans: index.plans.clone(),
        });
        state.headers = Some(self.headers.clone());
        reader.1 = Some(from..to);
        Ok(Some(reader))
    }
}
