//! Intersect origin-relative record pointers with the replica's local windows.
//! A pointer's low word is a one-based member ordinal, never a physical offset.
use super::Reader;
use crate::{Error, RowSelection, TIME_HOUR_MS, error, replication::Window};
use std::{ops::Range, sync::Arc};

pub(super) struct RecordPointers {
    origin: u64,
    sorted: Vec<u64>,
    _lease: crate::MemoryLease,
}

/// The exact publication against which this reader can accept addresses.
pub struct PostingWindow<'a> {
    pub time: &'a crate::TimeTrie,
    pub hours: &'a [u64],
    reader: &'a Reader,
}

impl PostingWindow<'_> {
    pub fn range(&self) -> Range<u64> {
        let header = self.time.header();
        self.reader.1.clone().unwrap_or(header.first..header.sealed)
    }

    pub fn rows(&self, ordinal: usize, leaf: &crate::TimeLeaf) -> Result<Range<usize>, Error> {
        Ok(self.reader.row_range(ordinal)?.unwrap_or(0..usize::try_from(leaf.count).map_err(|_| Error::Overflow)?))
    }
}

impl Reader {
    pub fn posting_window(&self) -> Option<PostingWindow<'_>> {
        let selection = &self.0.index.as_ref()?.selection;
        Some(PostingWindow { time: &selection.time, hours: &selection.hours, reader: self })
    }

    /// Apply a sorted, duplicate-free batch for the same resource and published
    /// timeline. The caller binds the resource; the reader verifies the publication.
    pub fn record_pointers(&self, stamp: &Window, bytes: &[u8]) -> Result<Self, Error> {
        let index = self
            .0
            .index
            .as_ref()
            .ok_or_else(|| error("record pointers require a published index"))?;
        let local = index.selection.time.header();
        if (stamp.generation, stamp.retained, stamp.sealed)
            != (local.generation, local.first, local.sealed)
        {
            return Err(error(
                "record pointers belong to a different time publication",
            ));
        }
        if bytes.len() % 8 != 0 {
            return Err(error("incomplete 64-bit record pointer"));
        }
        let lease = self.0.budget.reserve(bytes.len())?;
        let sorted: Vec<_> = bytes
            .chunks_exact(8)
            .map(|b| u64::from_le_bytes(b.try_into().unwrap()))
            .collect();
        if self.3.is_some() || !sorted.windows(2).all(|p| p[0] < p[1]) {
            return Err(error("expected one sorted, unique record pointer batch"));
        }
        // Selection order may follow query traversal. Validate each returned
        // hour without repeatedly scanning a multi-year list of selected hours.
        let mut hours = std::borrow::Cow::from(index.selection.hours.as_slice());
        if !sorted.is_empty() && !hours.is_sorted() {
            hours.to_mut().sort_unstable();
        }
        for group in sorted.chunk_by(|a, b| a >> 32 == b >> 32) {
            let hour = local
                .origin
                .checked_add((group[0] >> 32) * TIME_HOUR_MS)
                .ok_or(Error::Overflow)?;
            let leaf = index
                .selection
                .time
                .leaf(hour)?
                .ok_or_else(|| error("unknown record pointer hour"))?;
            if hours.binary_search(&hour).is_err()
                || group[0] as u32 == 0
                || u64::from(*group.last().unwrap() as u32) > leaf.count
            {
                return Err(error("record pointer outside the selected publication"));
            }
        }

        let mut view = self.clone();
        view.3 = Some(Arc::new(RecordPointers {
            origin: local.origin,
            sorted,
            _lease: lease,
        }));
        Ok(view)
    }
}

impl RecordPointers {
    pub(super) fn select(
        &self,
        hour: u64,
        window: impl FnOnce() -> Result<RowSelection, Error>,
    ) -> Result<RowSelection, Error> {
        let h = hour.checked_sub(self.origin).ok_or(Error::Overflow)? / TIME_HOUR_MS;
        let start = self.sorted.partition_point(|v| v >> 32 < h);
        let pointers = &self.sorted[start..];
        let end = pointers.partition_point(|v| v >> 32 == h);
        if end == 0 {
            return Ok(RowSelection::Range(0..0));
        }
        let mut spans: Vec<Range<usize>> = Vec::new();
        let mut append = |range: Range<usize>| {
            let values = &pointers[..end];
            let ordinal = |p: u64| (p as u32 - 1) as usize;
            let first = values.partition_point(|p| ordinal(*p) < range.start);
            for row in values[first..]
                .iter()
                .map(|p| ordinal(*p))
                .take_while(|r| *r < range.end)
            {
                if let Some(last) = spans.last_mut().filter(|r| r.end == row) {
                    last.end += 1;
                } else {
                    spans.push(row..row + 1);
                }
            }
        };
        match window()? {
            RowSelection::All => append(0..usize::MAX),
            RowSelection::Range(r) => append(r),
            RowSelection::Ranges(rs) => rs.into_iter().for_each(append),
        }
        Ok(RowSelection::Ranges(spans))
    }
}
