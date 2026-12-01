//! Ordered merge of per-Definition UUID groups, including retained continuations.
use super::{Binding, Page, Snapshot, Uuid, history_link};
use std::{cmp::Reverse, collections::BinaryHeap, io, sync::Arc};

impl Snapshot {
    fn groups_after(
        &self,
        binding: Binding,
        after: Option<Uuid>,
        sealed_hour: u64,
    ) -> impl Iterator<Item = io::Result<(Uuid, u64, u32, u64)>> + '_ {
        let fences = &self.view.sources[&binding].fences;
        let first = after.map_or(0, |key| {
            fences.partition_point(|(f, _)| *f <= key).saturating_sub(1)
        });
        let mut leaves = fences[first..].iter();
        let mut root: Option<Arc<Page>> = None;
        let mut slot = 0;
        std::iter::from_fn(move || {
            loop {
                if root.as_ref().is_none_or(|page| slot >= page.used()) {
                    let (_, number) = leaves.next()?;
                    match self
                        .cache
                        .read(&self.file, self.sequence(), *number, binding)
                    {
                        Ok(page) => root = Some(page),
                        Err(e) => return Some(Err(e)),
                    }
                    slot = 0;
                    continue;
                }
                let page = root.as_ref().unwrap();
                let at = slot;
                slot = page.end(at);
                let key = page.key(at);
                if after.is_some_and(|cursor| key <= cursor) {
                    continue;
                }
                let mut group = page.clone();
                let mut n = at;
                let mut count = 0;
                let mut latest = (0, 0);
                loop {
                    group.visit_entries(n, |revision, address| {
                        if address >> 32 < sealed_hour {
                            count += 1;
                            latest = (revision, address);
                        }
                    });
                    match history_link(&group, n).and_then(|next| {
                        next.map(|link| self.next_group(binding, key, link))
                            .transpose()
                    }) {
                        Ok(Some(child)) => {
                            group = child;
                            n = 0;
                        }
                        Ok(None) => break,
                        Err(e) => return Some(Err(e)),
                    }
                }
                if count > 0 {
                    return Some(Ok((key, count, latest.0, latest.1)));
                }
            }
        })
    }

    /// Emits distinct published objects in UUID order, with the latest revision's address and binding.
    pub fn objects(
        &self,
        after: Option<Uuid>,
        sealed_hour: u64,
        mut visit: impl FnMut(Uuid, u64, u32, u64, Binding) -> bool,
    ) -> io::Result<()> {
        let mut streams: Vec<_> = self
            .sources()
            .map(|(k, _, _)| (k, self.groups_after(k, after, sealed_hour)))
            .collect();
        let mut heads = BinaryHeap::new();
        for (i, (_, stream)) in streams.iter_mut().enumerate() {
            if let Some((id, count, r, addr)) = stream.next().transpose()? {
                heads.push(Reverse((id, i, count, r, addr)));
            }
        }
        while let Some(Reverse((id, mut i, mut count, r, addr))) = heads.pop() {
            let mut latest = (r, addr, streams[i].0);
            loop {
                if let Some((key, n, rev, address)) = streams[i].1.next().transpose()? {
                    heads.push(Reverse((key, i, n, rev, address)));
                }
                if heads.peek().is_none_or(|top| top.0.0 != id) {
                    break;
                }
                let Reverse((_, j, n, rev, address)) = heads.pop().unwrap();
                i = j;
                count += n;
                latest = latest.max((rev, address, streams[i].0));
            }
            if !visit(id, count, latest.0, latest.1, latest.2) {
                break;
            }
        }
        Ok(())
    }
}
