//! Reuse sealed metadata across sparse reads. Mutable data and its memory lease remain request-owned.
use crate::{
    Node, Result,
    publication::{Published, Snapshot, SnapshotKind},
};
use data_seeds::{MemoryLease, TimeTrie, summaries::SummaryBoxReader};
use std::{
    collections::HashMap,
    fs::File,
    sync::{Arc, Mutex, OnceLock},
};
use trie_trunk_taxonomy::registration::Route;

pub(super) struct View {
    generation: u64,
    pub time: TimeTrie,
    pub origin: Option<pil_codec::r#box::Box<'static>>,
    pub summary: Option<SummaryBoxReader<'static>>,
    pub packs: Option<Arc<File>>,
    pub index: Option<Arc<File>>,
    pub summaries: Option<Arc<File>>,
    pub index_length: u64,
    segments: OnceLock<std::result::Result<Vec<(u64, u64)>, String>>,
    size: usize,
    _memory: Vec<MemoryLease>,
}
impl View {
    fn open(files: Published, generation: u64) -> Result<Self> {
        let size =
            files.time.capacity() + files.footer.capacity() + files.summary_footer.capacity();
        let time = TimeTrie::open(Arc::new(files.time))?;
        let origin = if files.packs.is_some() {
            Some(pil_codec::r#box::Box::open_footer_owned(
                files.footer,
                files.length,
            )?)
        } else {
            None
        };
        let summary = if files.summaries.is_some() {
            Some(SummaryBoxReader::open_footer_owned(
                files.summary_footer,
                files.summary_length,
            )?)
        } else {
            None
        };
        Ok(Self {
            generation,
            time,
            origin,
            summary,
            packs: files.packs.map(Arc::new),
            index: files.index.map(Arc::new),
            summaries: files.summaries.map(Arc::new),
            index_length: files.index_length,
            segments: OnceLock::new(),
            size,
            _memory: files.memory,
        })
    }
    pub fn segments(&self) -> Result<&[(u64, u64)]> {
        self.segments
            .get_or_init(|| {
                let h = self.time.header();
                if h.first == h.sealed {
                    return Ok(Vec::new());
                }
                self.time
                    .range(h.first, h.sealed)
                    .map_err(|e| e.to_string())?
                    .filter_map(|leaf| match leaf {
                        Ok(l) if l.count == 0 => None,
                        result => Some(result.map(|l| (l.start, l.end)).map_err(|e| e.to_string())),
                    })
                    .collect()
            })
            .as_ref()
            .map(Vec::as_slice)
            .map_err(|e| e.clone().into())
    }
}
#[derive(Default)]
pub(super) struct Cache(Mutex<HashMap<String, Arc<View>>>);
impl Cache {
    pub fn select(
        &self,
        node: &Node,
        route: &Route,
        ranges: &[(u64, u64)],
        kind: SnapshotKind,
        now: u64,
    ) -> Result<(Snapshot, Arc<View>)> {
        let storage = route.event_storage()?;
        let key = format!("{}/{}", storage.directory, storage.stem);
        let cached = self
            .0
            .lock()
            .map_err(|_| "Publication cache poisoned")?
            .get(&key)
            .cloned();
        // A temporarily unavailable datastore can return under the same sealed
        // generation. Reopen it on the next Packs request.
        let known = cached
            .as_ref()
            .filter(|view| !matches!(kind, SnapshotKind::Packs) || view.packs.is_some())
            .map(|view| view.generation);
        let mut snap = node.publication(route.branch, ranges, kind, known, now)?;
        let view = match snap.published.take() {
            None => cached.ok_or("Missing cached publication")?,
            Some(files) => {
                let view = Arc::new(View::open(files, snap.generation)?);
                let mut cache = self.0.lock().map_err(|_| "Publication cache poisoned")?;
                if cache.get(&key).is_none_or(|v| {
                    v.generation < view.generation
                        || v.generation == view.generation
                            && v.packs.is_none()
                            && view.packs.is_some()
                }) {
                    let max = node.memory.limit() / 4;
                    if view.size <= max {
                        cache.remove(&key);
                        if cache.len() >= 128
                            || cache.values().map(|v| v.size).sum::<usize>() + view.size > max
                        {
                            cache.clear()
                        }
                        cache.insert(key, view.clone());
                    }
                }
                view
            }
        };
        Ok((snap, view))
    }
}
