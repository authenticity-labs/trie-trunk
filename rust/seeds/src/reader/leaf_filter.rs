//! Screen published row ordinals with the existing hour index. A leaf number
//! belongs to a Definition root; a number alone never identifies the version.
use super::{
    Reader,
    index::{Indexes, WindowReader},
};
use crate::{
    Error, LeafTrie, RowSelection, SeedDefinition, SourceFilter, error,
    query::{Expression, NativeRow},
};
use std::{
    ops::Range,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

/// The cursor retains the unread ranges and index page across cooperative polls.
pub(crate) struct IndexWindow {
    reader: WindowReader,
    remaining: std::vec::IntoIter<Range<usize>>,
    roots: Vec<Root>,
    metadata: Option<Arc<super::Metadata>>,
    clean_root: Option<usize>,
    has_shapes: bool,
}

struct Root {
    definition: Arc<SeedDefinition>,
    trie: Option<Arc<LeafTrie>>,
    expr: Arc<Expression>,
    has_fields: bool,
    shape_mask: Option<Arc<super::shape_filter::RejectMask>>,
    cache: [Option<(u16, Option<bool>)>; 64],
}

struct LeafRow<'a> {
    trie: &'a LeafTrie,
    id: u16,
}
impl NativeRow for LeafRow<'_> {
    fn native_value(&self, field: usize) -> Result<pil_codec::api::NativeValue<'_>, Error> {
        self.trie
            .value(self.id, field)?
            .ok_or_else(|| error("field outside leaf"))
    }
    fn is_present(&self, field: usize) -> Result<bool, Error> {
        self.trie.covers(self.id, field)
    }
}

// An uncovered atom requires the PAC. A false conjunct or true disjunct
// still decides its parent. Unknown comparisons stay unresolved under NOT.
fn test(expr: &Expression, row: &LeafRow<'_>) -> Result<Option<bool>, Error> {
    match expr {
        // The full UUID also needs the time for this specific event.
        Expression::EventId(..) => Ok(None),
        Expression::And(parts) | Expression::Or(parts) => {
            let decisive = matches!(expr, Expression::Or(_));
            let mut complete = true;
            for p in parts {
                match test(p, row)? {
                    Some(v) if v == decisive => return Ok(Some(v)),
                    None => complete = false,
                    _ => {}
                }
            }
            Ok(complete.then_some(!decisive))
        }
        Expression::Not(p) => Ok(test(p, row)?.map(|v| !v)),
        _ => {
            if let Some(f) = expr.field() {
                if !row.is_present(f)? {
                    return Ok(None);
                }
            }
            expr.evaluate(row)
        }
    }
}
impl Root {
    fn matches(&mut self, id: u16) -> Result<Option<bool>, Error> {
        let slot = id as usize % self.cache.len();
        if let Some((leaf, result)) = self.cache[slot] {
            if leaf == id {
                return Ok(result);
            }
        }
        let result = self.evaluate(id)?;
        self.cache[slot] = Some((id, result));
        Ok(result)
    }

    // Only choose an access path here. The selected path always evaluates the
    // query, even if a publication or replica supplied an incomplete histogram.
    fn expects_only_unresolved(&self, hour: u64, rows: u64) -> Result<bool, Error> {
        let Some(counts) = self.trie.as_ref().and_then(|tree| tree.frequencies.get(hour)) else {
            return Ok(false);
        };
        let mut total = 0u64;
        for &(id, count) in counts {
            if self.evaluate(id)?.is_some() { return Ok(false); }
            total += u64::from(count);
        }
        Ok(total == rows)
    }

    fn evaluate(&self, id: u16) -> Result<Option<bool>, Error> {
        let Some(trie) = self.trie.as_deref() else {
            return Ok(None);
        };
        if id == 0 || id as usize > trie.len() || !self.has_fields {
            return Ok(None);
        }
        test(&self.expr, &LeafRow { trie, id })
    }
}

impl Indexes {
    pub(super) fn prune(
        &self,
        reader: &Reader,
        ordinal: usize,
        query: &mut SourceFilter<'_>,
        cancel: &AtomicBool,
        sought: bool,
    ) -> Result<(RowSelection, bool), Error> {
        let mut index = if let Some(index) = query.window.take() {
            index
        } else {
            if self
                .plans
                .values()
                .all(|p| p.leaves.as_ref().is_none_or(|r| r.is_empty()))
            {
                return Ok((reader.selected_rows(ordinal)?, false));
            }
            let mut roots = Vec::new();
            let mut has_shapes = false;
            let mut useful = false;
            for plan in self.plans.values() {
                let Some(expr) = query.expression(&plan.definition, sought) else {
                    return Ok((reader.selected_rows(ordinal)?, false));
                };
                let mut fields = Vec::new();
                expr.fields(&mut fields);
                fields.sort_unstable();
                fields.dedup();
                let trie = plan.leaves.as_deref();
                useful |= !fields.is_empty()
                    && trie.is_some_and(|r| fields.iter().any(|&f| r.has_field(f)));
                let shape_mask = trie.and_then(|root| {
                    if root.shapes.width == 0 {
                        return None;
                    }
                    let key = (root as *const LeafTrie as usize, Arc::as_ptr(&expr) as usize);
                    query.shape_masks.entry(key).or_insert_with(||
                        super::shape_filter::compile(&root.shapes, &expr, &reader.0.budget)
                    ).clone()
                });
                has_shapes |= shape_mask.is_some();
                roots.push(Root {
                    definition: plan.definition.clone(),
                    trie: plan.leaves.clone(),
                    expr,
                    has_fields: !fields.is_empty(),
                    shape_mask,
                    cache: [None; 64],
                });
            }
            if !useful && !has_shapes {
                return Ok((reader.selected_rows(ordinal)?, false));
            }
            let time = self.published_hour(ordinal, reader.0.selection.addresses[ordinal])?;
            has_shapes &= time.has_shapes();
            if !useful && !has_shapes {return Ok((reader.selected_rows(ordinal)?, false));}
            let count = usize::try_from(time.count).map_err(|_| Error::Overflow)?;
            let mut ranges = match reader.selected_rows(ordinal)? {
                RowSelection::All => vec![0..count],
                RowSelection::Range(r) => vec![r],
                RowSelection::Ranges(v) => v,
            };
            #[cfg(feature = "planner-lab")]
            let adaptive = query.access == crate::planner_lab::Access::Adaptive;
            #[cfg(not(feature = "planner-lab"))]
            let adaptive = true;
            if adaptive && !has_shapes && roots.len() == 1 && ranges.as_slice() == [0..count]
                && roots[0].expects_only_unresolved(time.hour, time.count)? {
                return Ok((RowSelection::Range(0..count), false));
            }
            ranges.retain(|r| !r.is_empty());
            if ranges.is_empty() {
                return Ok((RowSelection::Range(0..0), false));
            }
            IndexWindow {
                reader: WindowReader::new(
                    self.rows(reader.0.storage.clone(), reader.0.budget.clone(), &time)?,
                    16384,
                ),
                remaining: ranges.into_iter(),
                roots,
                metadata: None,
                clean_root: None,
                has_shapes,
            }
        };
        let roots = &mut index.roots;
        let mut selection: Vec<Range<usize>> = Vec::new();
        let mut proven = true;
        let mut candidates = 0;
        let goal = query.scan_goal();
        while selection.len() < 512 && candidates < goal && query.work_left() > 0 {
            let Some(range) = index.remaining.as_mut_slice().first_mut() else {
                break;
            };
            let row = range.start;
            if cancel.load(Ordering::Relaxed) {
                return Err(error("query cancelled"));
            }
            let (_, leaf) = index.reader.row(row)?;
            let mut end = range
                .end
                .min(row.saturating_add(query.work_left().min(256)));
            // With no version directory in Time, first try a decision common
            // to every registered root. Only disagreements require PAC metadata.
            let mut result = if let Some(i) = index.clean_root {
                roots[i].matches(leaf)?
            } else {
                roots[0].matches(leaf).unwrap_or(None)
            };
            let mut root_index = index.clean_root.unwrap_or(0);
            if index.clean_root.is_none() && roots.len() > 1
                && ((index.has_shapes && result.is_none()) || roots.iter_mut().skip(1)
                    .any(|r| r.matches(leaf).unwrap_or(None) != result))
            {
                if index.metadata.is_none() {
                    index.metadata = Some(reader.metadata(ordinal)?);
                }
                let m = index.metadata.as_ref().unwrap();
                let d = if let Some(dir) = m.plan.version_directory() {
                    let entry = dir
                        .range(row as u64)
                        .ok_or_else(|| error("missing row version"))?;
                    end = end.min(usize::try_from(entry.end).map_err(|_| Error::Overflow)?);
                    reader
                        .0
                        .scope
                        .definition(u16::try_from(entry.definition).map_err(|_| Error::Overflow)?)?
                } else {
                    &m.definition
                };
                let i = roots
                    .iter()
                    .position(|r| r.definition.same_as(d))
                    .ok_or_else(|| error("unknown leaf root"))?;
                if m.plan.version_directory().is_none() {
                    index.clean_root = Some(i);
                }
                root_index = i;
                result = roots[i].matches(leaf)?;
            }
            let start = row;
            let row = if result.is_none() && index.has_shapes && let Some(mask) = &roots[root_index].shape_mask {
                let reject = mask.rejects(index.reader.shape(start)?);
                if reject {
                    result = Some(false);
                } else {
                    end = end.min(start.saturating_add(goal.saturating_sub(candidates).max(1)));
                }
                let mut next = start + 1;
                while next < end && index.reader.row(next)?.1 == leaf
                    && mask.rejects(index.reader.shape(next)?) == reject
                {
                    next += 1;
                }
                next
            } else {
                if result != Some(false) {
                    end = end.min(start.saturating_add(goal.saturating_sub(candidates).max(1)));
                }
                index.reader.same_leaf_end(start, end, leaf)?
            };
            query.consume(row - start);
            range.start = row;
            if row == range.end {
                index.remaining.next();
            }
            if result == Some(false) {
                continue;
            }
            proven &= result == Some(true);
            if let Some(last) = selection.last_mut().filter(|r| r.end == start) {
                last.end = row;
            } else {
                selection.push(start..row);
            }
            candidates += row - start;
        }
        // Resume at the first unexamined ordinal, including when the preceding
        // page contains candidates that still need a payload predicate.
        let pending = !index.remaining.as_slice().is_empty();
        query.resume(pending.then_some(index));
        Ok((RowSelection::Ranges(selection), proven))
    }
}

impl Reader {
    /// Routing evidence only. No PAC is opened and incomplete evidence may
    /// change the chosen execution path but cannot change its result.
    pub fn prefers_direct_text(&self, query: &crate::Query) -> Result<bool, Error> {
        let Some(window) = self.posting_window() else {
            return Ok(true);
        };
        let index = self.0.index.as_ref().unwrap();
        // Indexed lookup has a per-hour cost. A small resident selection can
        // be cheaper even when a deep lookup returns just one ordinal.
        let local_budget = window.hours.len().saturating_mul(512);
        let mut hours = Vec::with_capacity(window.hours.len());
        let mut total = 0usize;
        let mut all_local = true;
        for (i, &hour) in window.hours.iter().enumerate() {
            let address = self.0.selection.addresses[i];
            let leaf = index.published_hour(i, address)?;
            let rows = window.rows(i, &leaf)?;
            if rows.is_empty() {
                continue;
            }
            let resident = self
                .0
                .storage
                .pack_resident(self.0.selection.file, address, hour).unwrap_or(false);
            total = total.saturating_add(rows.len());
            all_local &= resident;
            hours.push((leaf, rows, resident));
        }
        if all_local && total <= local_budget {
            return Ok(true);
        }
        let mut plans = index.plans.values();
        let Some(plan) = plans.next() else {
            return Ok(false);
        };
        if plans.next().is_some() {
            return Ok(false);
        }
        let Some(tree) = plan.leaves.as_deref() else {
            return Ok(false);
        };
        let expr = query.index_expression(&plan.definition)?;
        let shapes = super::shape_filter::compile(&tree.shapes, &expr, &self.0.budget);
        let mut fields = Vec::new();
        expr.fields(&mut fields);
        let has_fields = fields.iter().any(|&f| tree.has_field(f));
        if !has_fields && shapes.is_none() {
            return Ok(false);
        }
        let mut state = Root {
            definition: plan.definition.clone(),
            trie: plan.leaves.clone(),
            expr,
            has_fields,
            shape_mask: None,
            cache: [None; 64],
        };
        let mut candidates = 0usize;
        let mut inspected = 0usize;
        for (leaf, rows, resident) in hours {
            let mut reader = WindowReader::new(
                index.rows(self.0.storage.clone(), self.0.budget.clone(), &leaf)?,
                16384,
            );
            let mut i = rows.start;
            while i < rows.end {
                if inspected >= 131072 {
                    return Ok(false);
                }
                let (_, id) = reader.row(i)?;
                let end = reader.same_leaf_end(i, rows.end, id)?;
                inspected += end - i;
                if state.matches(id)? != Some(false) {
                    for ordinal in i..end {
                        if let Some(mask) = &shapes
                            && mask.rejects(reader.shape(ordinal)?)
                        {
                            continue;
                        }
                        candidates += 1;
                        if !resident || candidates > local_budget {
                            return Ok(false);
                        }
                    }
                }
                i = end;
            }
        }
        Ok(true)
    }
}
