//! Bounded Pack payload windows. The codec owns all metadata interpretation;
//! this adapter owns positional I/O, publication lifetime, and admission.
use super::{Storage, read_exact};
use crate::{Error, MemoryBudget, MemoryLease, error};
use pil_codec::api::{PackMemberReader, PackMetadata, PillView};
use std::{
    ops::Range,
    sync::{Arc, Mutex, Weak},
};

pub(crate) struct PagedPack {
    pub metadata: Arc<PackMetadata>,
    pub storage: Arc<dyn Storage>,
    pub budget: MemoryBudget,
    pub file: u64,
    pub address: u64,
    pub window: Mutex<Weak<Window>>,
}
impl PagedPack {
    pub fn reader(self: &Arc<Self>) -> PagedReader {
        PagedReader {
            decoder: self.metadata.reader(),
            pack: self.clone(),
            window: None,
            end: self.metadata.byte_length(),
        }
    }
    fn window(&self, span: &Range<usize>, end: usize, previous: Option<Arc<Window>>) -> Result<Arc<Window>, Error> {
        let mut cached = self
            .window
            .lock()
            .map_err(|_| error("Pack window cache poisoned"))?;
        if let Some(window) = cached.upgrade() {
            if window.contains(span) {
                return Ok(window);
            }
        }
        let end = span
            .start
            .saturating_add(64 * 1024)
            .min(end)
            .max(span.end);
        let length = end - span.start;
        // Refill an exclusively held buffer during a sequential scan. A window
        // still pinned by a result reader must keep its original bytes.
        let reusable = previous.and_then(|old| Arc::try_unwrap(old).ok())
            .filter(|old| old.bytes.len() == length);
        let mut window = match reusable {
            Some(window) => window,
            None => {
                let memory = self.budget.reserve(length)?;
                let mut bytes = Vec::new();
                bytes.try_reserve_exact(length).map_err(|_| error("Pack window allocation failed"))?;
                bytes.resize(length, 0);
                Window { extent: span.start..end, bytes, _memory: memory }
            }
        };
        let at = self
            .address
            .checked_add(span.start as u64)
            .ok_or(Error::Overflow)?;
        read_exact(self.storage.as_ref(), self.file, at, &mut window.bytes)?;
        window.extent = span.start..end;
        let window = Arc::new(window);
        *cached = Arc::downgrade(&window);
        Ok(window)
    }
}
// Only active readers retain payload windows. The shared slot is weak: it
// deduplicates concurrent reads without turning each Pack into a resident cache.
pub(crate) struct Window {
    extent: Range<usize>,
    bytes: Vec<u8>,
    _memory: MemoryLease,
}
impl Window {
    fn contains(&self, span: &Range<usize>) -> bool {
        span.start >= self.extent.start && span.end <= self.extent.end
    }
}
pub(crate) struct PagedReader {
    decoder: PackMemberReader,
    pack: Arc<PagedPack>,
    window: Option<Arc<Window>>,
    end: usize,
}
impl PagedReader {
    pub fn through(&mut self, last:usize)->Result<(),Error> {
        self.end=self.pack.metadata.member(last)?.end;
        Ok(())
    }
    pub fn get(&mut self, ordinal: usize) -> Result<PillView<'_>, Error> {
        self.decoder.read_with(ordinal, |span| {
            if span.is_empty() {
                return Ok(&[]);
            }
            if self.window.as_ref().is_none_or(|window| !window.contains(&span)) {
                self.window = Some(self.pack.window(&span, self.end, self.window.take())?);
            }
            let window = self.window.as_ref().unwrap();
            let start = span.start - window.extent.start;
            Ok(&window.bytes[start..start + span.len()])
        })
    }
}
