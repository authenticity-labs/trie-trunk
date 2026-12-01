//! Positioned summary collection over the shared registered reader/reducer.
//! Only a footer and selected daily PACs are read, never the whole datastore.
use crate::{
    Node, Result,
    read::{bounded, within},
};
use data_seeds::summaries::{SUMMARY_DAY_MS, SummaryBoxReader, SummaryReader, SummaryReport};
use data_seeds::{Predicate, TIME_HOUR_MS};
use serde_json::{Value, json};
use std::fs::File;
use trunk_uuid_index::positional::FileExt;

impl Node {
    pub(crate) fn sources(&self, branches: &[u16]) -> Result<Vec<(u16, String)>> {
        let registry = self.trie();
        if let Some(stores) = self.read_cache.lock().map_err(|_| "Read cache poisoned")?.sources(&registry, branches) {
            return Ok(stores);
        }
        let mut seen = std::collections::HashSet::new();
        let mut out = Vec::new();
        for &branch in branches {
            for version in registry.branch_versions(branch)? {
                let route = registry.route(version)?;
                if route.pods()?.is_some() {
                    continue;
                }
                let storage = route.storage()?;
                let base = format!("{}/{}", storage.directory, storage.stem);
                if seen.insert(base.clone()) {
                    out.push((version, base));
                }
            }
        }
        self.read_cache.lock().map_err(|_| "Read cache poisoned")?.remember_sources(registry, branches, &out);
        Ok(out)
    }

    /// Read occupied hours across the selected physical stores and their open heads.
    pub fn time_bounds(&self, branches: &[u16]) -> Result<Option<[u64; 2]>> {
        let runtime = self.runtime.lock().map_err(|_| "Trunk writer poisoned")?;
        let mut bounds: Option<[u64; 2]> = None;
        let mut include = |from: u64, to: u64| {
            let extent = bounds.get_or_insert([from, to]);
            extent[0] = extent[0].min(from);
            extent[1] = extent[1].max(to);
        };
        for (_, base) in self.sources(branches)? {
            if let Some(trie) = self.published_time(&format!("{base}.time"))? {
                if let Some(range) = trie.occupied()? { include(range.start, range.end); }
            }
            for (hour, count) in runtime.counts(&base) {
                if count > 0 { include(hour, hour.checked_add(TIME_HOUR_MS).ok_or("hour overflow")?); }
            }
        }
        Ok(bounds)
    }

    pub fn timeline(&self, branches: &[u16], from: u64, to: u64) -> Result<Value> {
        self.timeline_with_report(branches, from, to, None)
    }

    fn timeline_with_report(&self, branches: &[u16], from: u64, to: u64, mut report: Option<&mut SummaryReport>) -> Result<Value> {
        let from = from / TIME_HOUR_MS * TIME_HOUR_MS;
        let to = to
            .checked_add(TIME_HOUR_MS - 1)
            .ok_or("Time window overflow")?
            / TIME_HOUR_MS
            * TIME_HOUR_MS;
        if from >= to || (to - from) / TIME_HOUR_MS > 8 * 366 * 24 {
            return Err("Invalid time window".into());
        }
        let mut counts = vec![0u64; ((to - from) / TIME_HOUR_MS) as usize];
        let mut errors = counts.clone();
        let mut received = 0usize;
        let mut first: Option<u64> = None;
        let runtime = self.runtime.lock().map_err(|_| "Native writer poisoned")?;
        for (branch, base) in self.sources(branches)? {
            let Some(time) = self.published_time(&format!("{base}.time"))? else { continue; };
            first = Some(first.map_or(time.header().first, |value| value.min(time.header().first)));
            let mut branch_counts = report.as_ref().map(|_| vec![0u64; counts.len()]);
            for (hour, count) in runtime.counts(&base) {
                if hour >= from && hour < to {
                    let slot = ((hour - from) / TIME_HOUR_MS) as usize;
                    counts[slot] += count;
                    if let Some(rows) = &mut branch_counts { rows[slot] += count; }
                    received += 1;
                }
            }
            let is_error = self.trie().route(branch)?.source()?.ends_with("/error");
            for leaf in time.range(from, to)? {
                let leaf = leaf?;
                let slot = ((leaf.hour - from) / TIME_HOUR_MS) as usize;
                counts[slot] = counts[slot]
                    .checked_add(leaf.count)
                    .ok_or("Count overflow")?;
                if let Some(rows) = &mut branch_counts { rows[slot] += leaf.count; }
                if is_error {
                    errors[slot] = errors[slot]
                        .checked_add(leaf.count)
                        .ok_or("Count overflow")?;
                }
                received += 1;
            }
            if let (Some(report), Some(rows)) = (report.as_deref_mut(), branch_counts) {
                // Physical generations can overlap in time under the same logical resource.
                report.read_hours(&base, from, &rows)?;
            }
        }
        let total = counts
            .iter()
            .try_fold(0u64, |a, b| a.checked_add(*b))
            .ok_or("Count overflow")?;
        let mut window = json!({"from":from,"to":to,"counts":counts,"errors":errors,
            "count":total,"receivedHours":received});
        if let Some(first) = first {
            window["first"] = first.into();
        }
        Ok(window)
    }

    pub fn dashboard(&self, branches: &[u16], from: u64, to: u64) -> Result<Value> {
        let span = to.checked_sub(from).ok_or("Invalid dashboard window")?;
        let step = if span <= 7 * SUMMARY_DAY_MS { TIME_HOUR_MS } else { SUMMARY_DAY_MS };
        let mut result = self.summaries(branches, from, to, step, "duration", &Predicate::All)?;
        let dashboard = &mut result["dashboard"];
        if dashboard["totals"]["events"].as_u64() != Some(0) {
            dashboard["activity"] = self.timeline(branches, from, to)?;
            return Ok(dashboard.take());
        }

        let start = from / TIME_HOUR_MS * TIME_HOUR_MS;
        let end = to.div_ceil(TIME_HOUR_MS).checked_mul(TIME_HOUR_MS).ok_or("Dashboard time overflow")?;
        let mut report = SummaryReport::new(start, end, step, "")?.memory_budget(self.memory.clone())?;
        let activity = self.timeline_with_report(branches, start, end, Some(&mut report))?;
        let mut indexed = report.finish()?["dashboard"].take();
        indexed["activity"] = activity;
        Ok(indexed)
    }

    pub fn summaries(
        &self,
        branches: &[u16],
        from: u64,
        to: u64,
        step: u64,
        metric: &str,
        predicate: &Predicate,
    ) -> Result<Value> {
        let mut report =
            SummaryReport::new(from, to, step, metric)?.memory_budget(self.memory.clone())?;
        let missing = self.summary_read(branches, from, to, |_, source, reader| {
            report.consume(reader, source, from, to, predicate)?;
            Ok(())
        })?;
        let mut result = report.finish()?;
        if !missing.is_empty() {
            result["summary"]["coverage"]["complete"] = false.into();
        }
        result["missing"] = json!(missing);
        Ok(result)
    }

    pub(crate) fn replica_summary(&self, base: &str, day: u64) -> Result<Option<Vec<u8>>> {
        let path = self.root.join(format!("{base}.{day}.summ.live"));
        if path.try_exists()? { Ok(Some(bounded(&path, 16 << 20)?)) } else { Ok(None) }
    }

    fn summary_read(
        &self,
        branches: &[u16],
        from: u64,
        to: u64,
        mut visit: impl FnMut(u16, &str, &mut SummaryReader) -> Result<()>,
    ) -> Result<Vec<Value>> {
        let mut runtime = self.runtime.lock().map_err(|_| "Native writer poisoned")?;
        let mut missing = Vec::new();
        for (branch, base) in self.sources(branches)? {
            let path = format!("{base}.time");
            let Some(time) = self.published_time(&path)? else { continue; };
            missing.extend(self.read_source_summaries(branch, &base, time.header(), from..to, &mut runtime, &mut visit)?);
        }
        Ok(missing)
    }

    pub(crate) fn read_source_summaries(
        &self, branch: u16, base: &str, header: &data_seeds::TimeHeader, window: std::ops::Range<u64>,
        runtime: &mut crate::ingress::Runtime,
        mut visit: impl FnMut(u16, &str, &mut SummaryReader) -> Result<()>,
    ) -> Result<Vec<Value>> {
        let mut missing = Vec::new();
        let source = self.trie().route(branch)?.source()?;
        let summary_path = format!("{base}.summ");
        let calendar = data_seeds::summaries::SummaryCalendar::new(header.summary_offset)?;
        let first = calendar.day(header.first)?.start;
        let begin = calendar.day(window.start.max(header.first))?.start;
        let end = window.end.min(
            runtime
                .counts(base)
                .iter()
                .map(|(h, _)| h + TIME_HOUR_MS)
                .max()
                .unwrap_or(header.sealed)
                .max(header.sealed),
        );
        if begin >= end {
            return Ok(missing);
        }
        let file = File::open(within(&self.root, &summary_path)?)?;
        let version = crate::publication::FileVersion::opened(&file)?;
        let registry = self.trie();
        let mut directory = None;
        let mut at = begin;
        while at < end {
            let cached = self.read_cache.lock().map_err(|_| "Read cache poisoned")?
                .take_day(branch, at, version, &registry);
            let (mut reader, charge) = if let Some(day) = cached {
                day
            } else {
                // The cache validates both the open file and its registered Definition.
                // Only a miss needs a BOX directory, shared across misses in this read.
                if directory.is_none() {
                    let (footer, length, lease) = crate::publication::footer(&file, &self.memory)?;
                    directory = Some((SummaryBoxReader::open_footer_owned(footer, length)?, lease));
                }
                let index = &directory.as_ref().unwrap().0;
                let ordinal = usize::try_from((at - first) / SUMMARY_DAY_MS)?;
                if ordinal >= index.len() {
                    if let Some(mut reader) = runtime.summary(self, base, at)? {
                        visit(branch, &source, &mut reader)?;
                    } else if let Some(bytes) = self.replica_summary(base, at)? {
                        let mut reader = SummaryReader::registered(registry.registered(), branch, bytes, at)?;
                        visit(branch, &source, &mut reader)?;
                    } else {
                        missing.push(json!({"source":source,"from":at,"to":(at+SUMMARY_DAY_MS).min(end)}));
                    }
                    at += SUMMARY_DAY_MS;
                    continue;
                }
                let range = index.storage_range(ordinal)?;
                let size = usize::try_from(range.end - range.start)?;
                let charge = self.memory.reserve(size)?;
                let mut bytes = vec![0; size];
                file.read_exact_at(&mut bytes, range.start)?;
                (SummaryReader::registered(registry.registered(), branch, bytes, at)?, charge)
            };
            visit(branch, &source, &mut reader)?;
            drop(charge);
            self.read_cache.lock().map_err(|_| "Read cache poisoned")?
                .remember_day(branch, at, version, registry.clone(), reader, &self.memory);
            at = at
                .checked_add(SUMMARY_DAY_MS)
                .ok_or("Summary window overflow")?;
        }
        Ok(missing)
    }

    pub fn summary_table(
        &self,
        branches: &[u16],
        from: u64,
        to: u64,
        plan: &Value,
        context: &Value,
    ) -> Result<Value> {
        self.aggregate(branches, from, to, plan, context, || Ok(()))
    }

    pub(crate) fn aggregate(
        &self,
        branches: &[u16],
        from: u64,
        to: u64,
        plan: &Value,
        context: &Value,
        check: impl Fn() -> Result<()>,
    ) -> Result<Value> {
        use data_seeds::summaries::{Coverage, SummaryTable};
        check()?;
        if plan["source"] == "current" {
            return self.current_table(branches,plan,context,check);
        }
        let mut runtime = self.runtime.lock().map_err(|_| "Native writer poisoned")?;
        let totals = plan["source"] != "summaries" && plan["relational"]["groupBy"].is_array();
        let mut coverage = Vec::new();
        let mut stores = std::collections::BTreeMap::new();
        let mut summary_sources = Vec::new();
        for (branch, base) in self.sources(branches)? {
            check()?;
            let path = format!("{base}.time");

            let trie = self.trie();
            let route = trie.route(branch)?;
            let digest = crate::presentation::hex(
                &trie.definitions()?.definitions()[route.definition as usize].digest,
            );
            if let Some(time) = self.published_time(&path)? {
                summary_sources.push((branch, base.clone(), time.header().clone(), digest.clone()));
                for leaf in time.range(from, to)? {
                    let leaf = leaf?;
                    coverage.push(Coverage {
                        source: route.source()?,
                        definition: digest.clone(),
                        time: leaf.hour,
                        count: leaf.count,
                    });
                }
            }
            for (hour, count) in runtime.counts(&base) {
                if hour < to && hour + TIME_HOUR_MS > from {
                    coverage.push(Coverage {
                        source: route.source()?,
                        definition: digest.clone(),
                        time: hour,
                        count,
                    });
                }
            }
            stores.insert((route.source()?, digest.clone()), (branch, base));
        }
        // An unbounded SQL session requests the full published calendar.
        let to = if to == u64::MAX {
            coverage
                .iter()
                .map(|r| r.time + TIME_HOUR_MS)
                .max()
                .unwrap_or(from.saturating_add(1))
        } else {
            to
        };
        let mut table = SummaryTable::new(plan, coverage, from, to)?
            .context(data_seeds::request::context(&json!({"context":context}))?)
            .memory_budget(self.memory.clone());
        if table.apply_hour_counts()? {
            return Ok(table.finish()?);
        }
        let mut missing = Vec::new();
        for (branch, base, header, digest) in summary_sources {
            missing.extend(self.read_source_summaries(branch, &base, &header, from..to, &mut runtime, |_, source, reader| {
                check()?;
                table.read(reader, source, &digest)?;
                Ok(())
            })?);
        }
        if totals {
            let mut cursors = Vec::new();
            for (source, digest, ranges) in table.remaining()? {
                check()?;
                let (branch, base) = &stores[&(source, digest)];
                let (start, end) = (ranges[0].0, ranges.last().unwrap().1);
                let mut inputs: Vec<Box<dyn data_seeds::PackSource>> = Vec::new();
                if let Some(reader) = self.reader(*branch, start, end)? {
                    inputs.push(Box::new(
                        reader.ranges(ranges.iter().map(|&(a, b)| a..b).collect())?,
                    ));
                }
                if let Some(live) = runtime.source_ranges(base, &ranges, &self.memory)? {
                    inputs.push(Box::new(live));
                }
                if !inputs.is_empty() {
                    cursors.push(self.cursor(inputs, table.event_query())?);
                }
            }
            drop(runtime);
            for mut cursor in cursors {
                loop {
                    check()?;
                    let slice = cursor.poll(256, 4096)?;
                    if !slice.batch.is_empty() {
                        table.events(&slice.batch)?;
                    }
                    if slice.done {
                        break;
                    }
                }
            }
        } else if !missing.is_empty() {
            return Err("Summary coverage is incomplete for the selected window".into());
        }
        Ok(table.finish()?)
    }
}
