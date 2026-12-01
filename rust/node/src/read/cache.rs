//! Reuse sealed branch bindings across time windows. Every query still chooses
//! its hours and opens its own cursor, including any unsealed input.
use crate::{Result, publication::FileVersion};
use data_seeds::{reader::PublishedReader, registration::Snapshot};
use std::{collections::VecDeque, fs, path::Path, sync::Arc};

pub(super) struct Binding {
    pub reader: PublishedReader,
    pub watch: Option<super::watch::Watch>,
    pub footer_bytes: usize,
    pub origin: Option<String>,
}

impl FileVersion {
    pub(super) fn read(path: &Path) -> Result<Option<Self>> {
        match fs::metadata(path) {
            Ok(m) => Ok(Some(Self::at(path, &m)?)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }
}

pub(super) struct Files {
    pub time: String,
    pub data: String,
    pub index: String,
    pub leaves: String,
}

impl Files {
    pub fn versions(&self, root: &Path) -> Result<[Option<FileVersion>; 4]> {
        let Some(time) = FileVersion::read(&root.join(&self.time))? else {
            return Ok([None, None, None, None]);
        };
        Ok([
            Some(time),
            FileVersion::read(&root.join(&self.data))?,
            FileVersion::read(&root.join(&self.index))?,
            FileVersion::read(&root.join(&self.leaves))?,
        ])
    }
}

struct Entry {
    branch: u16,
    registry: Snapshot,
    versions: [Option<FileVersion>; 4],
    binding: Arc<Binding>,
    source_bytes: usize,
}

#[derive(Default)]
pub(crate) struct Cache {
    entries: VecDeque<Entry>,
    sources: Option<SourceSelection>,
    days: VecDeque<SummaryDay>,
    times: VecDeque<PublishedTime>,
}

struct PublishedTime {
    path: std::path::PathBuf,
    version: FileVersion,
    trie: Arc<data_seeds::TimeTrie>,
    _lease: data_seeds::MemoryLease,
}

struct SummaryDay {
    branch: u16,
    first: u64,
    registry: Snapshot,
    file: FileVersion,
    reader: data_seeds::summaries::SummaryReader,
    bytes: usize,
    _lease: data_seeds::MemoryLease,
}

struct SourceSelection {
    registry: Snapshot,
    branches: Vec<u16>,
    stores: Vec<(u16, String)>,
}

impl Cache {
    pub(super) fn time(&mut self, path: &Path, version: FileVersion) -> Option<Arc<data_seeds::TimeTrie>> {
        let index = self.times.iter().position(|entry| entry.path == path)?;
        let entry = self.times.remove(index)?;
        if entry.version != version { return None; }
        let trie = entry.trie.clone();
        self.times.push_front(entry);
        Some(trie)
    }

    pub(super) fn remember_time(&mut self, path: &Path, version: FileVersion,
        trie: &Arc<data_seeds::TimeTrie>, budget: &data_seeds::MemoryBudget) {
        let bytes = trie.bytes().len();
        let limit = budget.limit() / 32;
        if bytes > limit { return; }
        self.times.retain(|entry| entry.path != path);
        while self.times.len() >= 64 || self.times.iter().map(|entry| entry.trie.bytes().len()).sum::<usize>() > limit - bytes {
            self.times.pop_back();
        }
        if let Ok(lease) = budget.reserve(bytes) {
            self.times.push_front(PublishedTime {
                path: path.to_owned(), version, trie: trie.clone(), _lease: lease,
            });
        }
    }

    pub(crate) fn take_day(&mut self, branch: u16, first: u64, file: FileVersion,
        registry: &Snapshot) -> Option<(data_seeds::summaries::SummaryReader, data_seeds::MemoryLease)> {
        let index = self.days.iter().position(|d| d.branch == branch && d.first == first)?;
        let day = self.days.remove(index)?;
        (day.file == file && std::ptr::eq(registry.registered(), day.registry.registered()))
            .then_some((day.reader, day._lease))
    }

    pub(crate) fn remember_day(&mut self, branch: u16, first: u64, file: FileVersion,
        registry: Snapshot, reader: data_seeds::summaries::SummaryReader, budget: &data_seeds::MemoryBudget) {
        let Some(bytes) = reader.retained_pack_bytes() else { return; };
        let limit = budget.limit() / 32;
        if bytes > limit { return; }
        while self.days.len() >= 64 || self.days.iter().map(|d| d.bytes).sum::<usize>() > limit - bytes {
            self.days.pop_back();
        }
        if let Ok(lease) = budget.reserve(bytes) {
            self.days.push_front(SummaryDay { branch, first, registry, file, reader, bytes, _lease: lease });
        }
    }

    pub(crate) fn sources(
        &self,
        registry: &Snapshot,
        branches: &[u16],
    ) -> Option<Vec<(u16, String)>> {
        let cached = self.sources.as_ref()?;
        (std::ptr::eq(registry.registered(), cached.registry.registered())
            && branches == cached.branches)
            .then(|| cached.stores.clone())
    }

    pub(crate) fn remember_sources(
        &mut self,
        registry: Snapshot,
        branches: &[u16],
        stores: &[(u16, String)],
    ) {
        if branches.len() <= 256 && stores.len() <= 256 {
            self.sources = Some(SourceSelection {
                registry,
                branches: branches.to_vec(),
                stores: stores.to_vec(),
            });
        }
    }

    pub(super) fn watched(&mut self, branch: u16, registry: &Snapshot) -> Option<Arc<Binding>> {
        let at = self.entries.iter().position(|e| e.branch == branch)?;
        self.entries[at].binding.watch.as_ref()?;
        let entry = self.entries.remove(at)?;
        if !std::ptr::eq(entry.registry.registered(), registry.registered())
            || !entry.binding.watch.as_ref()?.clean()
        {
            return None;
        }
        let binding = entry.binding.clone();
        self.entries.push_front(entry);
        Some(binding)
    }

    pub(super) fn lookup(
        &mut self,
        branch: u16,
        registry: &Snapshot,
        versions: &[Option<FileVersion>; 4],
    ) -> Option<Arc<Binding>> {
        let i = self.entries.iter().position(|e| e.branch == branch)?;
        let e = self.entries.remove(i)?;
        if !std::ptr::eq(e.registry.registered(), registry.registered()) || &e.versions != versions
        {
            return None;
        }
        let binding = e.binding.clone();
        self.entries.push_front(e);
        Some(binding)
    }

    pub(super) fn insert(
        &mut self,
        branch: u16,
        registry: Snapshot,
        versions: [Option<FileVersion>; 4],
        binding: Arc<Binding>,
        budget: usize,
    ) {
        // Limit retained timeline/leaf source bytes and open file pairs. Large
        // branches still work through the same binding without retaining it.
        let source_bytes = versions[0]
            .as_ref()
            .map_or(0, |v| v.length as usize)
            .saturating_add(binding.footer_bytes)
            .saturating_add(versions[3].as_ref().map_or(0, |v| v.length as usize));
        let limit = budget / 16;
        if source_bytes > limit {
            return;
        }
        self.entries.retain(|e| e.branch != branch);
        while self.entries.len() >= 8
            || self.entries.iter().map(|e| e.source_bytes).sum::<usize>() > limit - source_bytes
        {
            self.entries.pop_back();
        }
        self.entries.push_front(Entry {
            branch,
            registry,
            versions,
            binding,
            source_bytes,
        });
    }
}

#[cfg(test)]
impl Cache {
    pub(crate) fn probe_selection(&mut self, branch: u16, registry: &Snapshot, from: u64, to: u64)
        -> Result<Option<(f64, f64)>> {
        let start = std::time::Instant::now();
        let Some(binding) = self.watched(branch, registry) else { return Ok(None); };
        let found = std::time::Instant::now();
        std::hint::black_box(binding.reader.range(from, to)?);
        Ok(Some(((found-start).as_secs_f64()*1e6, found.elapsed().as_secs_f64()*1e6)))
    }
}
