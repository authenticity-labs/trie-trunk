//! Native I/O selection. Time, indexes, codecs and evaluation remain Seed APIs.
pub(crate) mod cache;
mod watch;
mod join;
use crate::{Node, Result};
use data_seeds::reader::{IndexSelection, PublishedReader};
use data_seeds::writer::NativeFiles;
use data_seeds::{Cursor, PackSource, Query, TimeTrie};
use std::{
    collections::HashMap,
    fs::File,
    io::Read,
    path::{Component, Path, PathBuf},
    sync::Arc,
};

pub(crate) fn within(root: &Path, relative: &str) -> Result<PathBuf> {
    Ok(within_canonical(&root.canonicalize()?, relative)?)
}

fn within_canonical(root: &Path, relative: &str) -> std::io::Result<PathBuf> {
    use std::io::{Error, ErrorKind};
    let relative = Path::new(relative);
    if relative
        .components()
        .any(|c| !matches!(c, Component::Normal(_)))
        || relative.as_os_str().is_empty()
    {
        return Err(Error::new(ErrorKind::InvalidInput, "Invalid resource path"));
    }
    let path = root.join(relative).canonicalize()?;
    if !path.starts_with(root) {
        return Err(Error::new(ErrorKind::PermissionDenied, "Resource escapes Trunk directory"));
    }
    Ok(path)
}
pub(crate) fn bounded(path: &Path, maximum: usize) -> Result<Vec<u8>> {
    let file = File::open(path)?;
    if file.metadata()?.len() > maximum as u64 {
        return Err("Metadata exceeds node limit".into());
    }
    let mut bytes = Vec::new();
    file.take(maximum as u64 + 1).read_to_end(&mut bytes)?;
    if bytes.len() > maximum {
        return Err("Metadata exceeds node limit".into());
    }
    Ok(bytes)
}

enum Input {
    Sealed(u16, data_seeds::reader::Reader),
    Live(u16, crate::ingress::LiveSource),
}

impl Node {
    /// Immutable timeline shared across windows. Registry bindings, open-hour
    /// counts and the selected coverage belong to the query.
    pub(crate) fn published_time(&self, relative: &str) -> Result<Option<Arc<TimeTrie>>> {
        use crate::publication::FileVersion;
        let path = match within_canonical(&self.root, relative) {
            Ok(path) => path,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        for _ in 0..2 {
            let Some(version) = FileVersion::read(&path)? else { return Ok(None); };
            if let Some(time) = self.read_cache.lock().map_err(|_| "Read cache poisoned")?
                .time(&path, version)
            {
                return Ok(Some(time));
            }
            let mut file = match File::open(&path) {
                Ok(file) => file,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                Err(e) => return Err(e.into()),
            };
            // Key the bytes to the descriptor we actually read. A publisher can
            // replace the path between the initial metadata check and open.
            let opened = FileVersion::of(&file.metadata()?);
            if opened.length > 16 << 20 { return Err("Metadata exceeds node limit".into()); }
            let mut bytes = vec![0; opened.length as usize];
            let read = file.read_exact(&mut bytes);
            if FileVersion::of(&file.metadata()?) != opened { continue; }
            read?;
            let time = Arc::new(TimeTrie::open(Arc::new(bytes))?);
            self.read_cache.lock().map_err(|_| "Read cache poisoned")?
                .remember_time(&path, opened, &time, &self.memory);
            return Ok(Some(time));
        }
        Err("Time trie changed while reading its publication".into())
    }

    pub fn catalog(&self) -> Result<serde_json::Value> {
        let runtime = self.runtime.lock().map_err(|_| "Native writer poisoned")?;
        let trie = self.trie();
        let resources = trie.definitions()?.resources();
        let mut out = std::collections::BTreeMap::<String, serde_json::Value>::new();
        for r in resources {
            let route = trie.route(r.branch)?;
            let storage = route.storage()?;
            let relative = format!("{}/{}.time", storage.directory, storage.stem);
            let window = if route.pods()?.is_none() && let Some(time) = self.published_time(&relative)? {
                Some(
                    serde_json::json!({"from":time.header().first,"to":runtime.counts(&format!("{}/{}",storage.directory,storage.stem)).iter().map(|(h,_)|h+data_seeds::TIME_HOUR_MS).max().unwrap_or(time.header().sealed).max(time.header().sealed)}),
                )
            } else {
                None
            };
            let source = route.source()?;
            let mut item = serde_json::json!({"route":route,"source":source,
                "definition":trie.registered().describe(r.definition)?,"window":window});
            if let Some(old) = out.get(&source) {
                let merged = match (old["window"].as_object(), item["window"].as_object()) {
                    (Some(a), Some(b)) => {
                        serde_json::json!({"from":a["from"].as_u64().unwrap().min(b["from"].as_u64().unwrap()),"to":a["to"].as_u64().unwrap().max(b["to"].as_u64().unwrap())})
                    }
                    (Some(_), None) => old["window"].clone(),
                    _ => item["window"].clone(),
                };
                if (
                    old["route"]["major"].as_u64(),
                    old["route"]["minor"].as_u64(),
                ) > (Some(route.major.into()), Some(route.minor.into()))
                {
                    item = old.clone();
                }
                item["window"] = merged;
            }
            out.insert(source, item);
        }
        Ok(serde_json::Value::Array(out.into_values().collect()))
    }

    /// Execute through the existing registered, positional native reader. No
    /// entire .beds file upload, client replica or host-side event filtering.
    pub fn query(&self, branch: u16, from: u64, to: u64, query: Query) -> Result<Cursor> {
        self.query_many(&[branch], from, to, query)
            .map(|(cursor, _)| cursor)
    }

    pub fn query_many(
        &self,
        branches: &[u16],
        from: u64,
        to: u64,
        query: Query,
    ) -> Result<(Cursor, Vec<u16>)> {
        if from >= to {
            return Err("Invalid query time window".into());
        }
        let mut runtime = self.runtime.lock().map_err(|_| "Native writer poisoned")?;
        let (readers, origins) = self.inputs(&mut runtime, branches, from, to, &query)?;
        drop(runtime);
        Ok((self.planned_cursor(readers, query)?, origins))
    }

    fn inputs(
        &self,
        runtime: &mut crate::ingress::Runtime,
        branches: &[u16],
        from: u64,
        to: u64,
        query: &Query,
    ) -> Result<(Vec<Input>, Vec<u16>)> {
        let mut readers = Vec::new();
        let mut origins = Vec::new();
        for (version, base) in self.sources(branches)? {
            if let Some(reader) = self.reader(version, from, to)? {
                let reader = self.summary_ranges(reader, version, &base, from..to, query, runtime)?;
                origins.extend(std::iter::repeat_n(version, reader.len()));
                readers.push(Input::Sealed(version, reader));
            }
            if let Some(reader) = runtime.source(&base, from, to, &self.memory)? {
                origins.extend(std::iter::repeat_n(version, reader.len()));
                readers.push(Input::Live(version, reader));
            }
        }
        Ok((readers, origins))
    }
    fn summary_ranges(&self, reader: data_seeds::reader::Reader, branch: u16, base: &str,
        window: std::ops::Range<u64>, query: &Query, runtime: &mut crate::ingress::Runtime) -> Result<data_seeds::reader::Reader> {
        use data_seeds::summaries::{SummarySelection, SummaryWindow};
        #[cfg(all(test, feature = "planner-lab"))]
        if !crate::engine_benchmark::SUMMARY_PRUNING.get() { return Ok(reader); }
        let definitions = reader.definitions();
        let Some((predicate, context)) = definitions.iter().find_map(|d| query.summary_range(d)) else { return Ok(reader); };
        let mut candidates = SummarySelection::new(window.clone())?;
        let timeline = reader.timeline().ok_or("Summary pruning requires the published time index")?;
        self.read_source_summaries(branch, base, timeline.header(), window.clone(), runtime, |_, _, day| {
            if day.sealed() {
                let extent = day.extent()?;
                let span = extent.start.max(window.start)..extent.end.min(window.end);
                if !span.is_empty() {
                    day.prune(&SummaryWindow::new(span)?, predicate, context, &mut candidates)?;
                }
            }
            Ok(())
        })?;
        let ranges = candidates.finish();
        if ranges.as_slice() == std::slice::from_ref(&window) { Ok(reader) } else { Ok(reader.ranges(ranges)?) }
    }

    fn planned_cursor(&self, inputs: Vec<Input>, query: Query) -> std::result::Result<Cursor, data_seeds::Error> {
        let watch = query.has_text_comparison() && {
            let mut branches: Vec<_> = inputs.iter().map(|input| match input {
                Input::Sealed(branch, _) | Input::Live(branch, _) => *branch,
            }).collect();
            branches.sort_unstable();
            branches.dedup();
            self.owns_search_branches(&branches, None).unwrap_or(false)
        };
        let mut readers: Vec<Box<dyn PackSource>> = Vec::with_capacity(inputs.len());
        for input in inputs {
            match input {
                Input::Sealed(branch, reader) => {
                    let reader = crate::event_postings::narrow(self, branch, reader, &query)
                        .map_err(|e| data_seeds::Error::Definition(e.to_string()))?;
                    readers.push(Box::new(reader));
                }
                Input::Live(_, live) => readers.push(Box::new(live)),
            }
        }
        let mut cursor = self.cursor(readers, query)?;
        if watch {
            let table = self.search_terms.clone();
            cursor.track_search_terms(Some(Box::new(move |key| table.record([key]))));
        }
        Ok(cursor)
    }

    pub(crate) fn cursor(
        &self,
        readers: Vec<Box<dyn PackSource>>,
        query: Query,
    ) -> std::result::Result<Cursor, data_seeds::Error> {
        data_seeds::reader::Reader::query_sources(readers, query)?
            .memory_budget(self.memory.clone())
    }

    pub(crate) fn reader(
        &self,
        branch: u16,
        from: u64,
        to: u64,
    ) -> Result<Option<data_seeds::reader::Reader>> {
        let trie = self.trie();
        let watched = self.read_cache.lock().map_err(|_| "Read cache poisoned")?.watched(branch, &trie);
        if let Some(binding) = watched {
            return Ok(binding.reader.range(from, to)?);
        }
        let route = trie.route(branch)?;
        let paths = route.event_storage()?;
        let base = format!("{}/{}", paths.directory, paths.stem);
        let storage = self.configuration.storage;
        let files = cache::Files {
            time: format!("{base}.time"),
            data: format!("{base}{}", storage.suffix()),
            index: format!("{base}.indx"),
            leaves: route.leaf_path()?,
        };
        let versions = files.versions(&self.root)?;
        if versions[0].is_none() {
            return Ok(None);
        }
        let cached = self
            .read_cache
            .lock()
            .map_err(|_| "Read cache poisoned")?
            .lookup(branch, &trie, &versions);
        let scope = route.source()?.split('/').map(str::to_owned).collect::<Vec<_>>();
        let watch = if cached.is_none() { watch::Watch::new(&self.root, &files, &scope) } else { None };
        let time = match &cached {
            Some(binding) => binding.reader.time().clone(),
            None => match self.published_time(&files.time)? {
                Some(time) => time,
                None => return Ok(None),
            },
        };
        let mut occupied = false;
        for leaf in time.range(from, to)? {
            if leaf?.count != 0 {
                occupied = true;
                break;
            }
        }
        if !occupied {
            return Ok(None);
        }
        let origin = if storage == crate::Storage::Browse {
            self.effective_policy(&scope)?
                .get("replication.origin")
                .map(|v| {
                    v.as_str()
                        .map(str::to_owned)
                        .ok_or("Invalid replication origin")
                })
                .transpose()?
        } else {
            None
        };
        let binding = if let Some(binding) = cached.filter(|b| b.origin == origin) {
            binding
        } else {
            let mut scope = trie.branches().select([branch]).packs()?;
            let path = within(&self.root, &files.data)?;
            let data = File::open(&path)?;
            let (footer, length, charge) = crate::publication::footer(&data, &self.memory)?;
            let footer_bytes = footer.len();
            let footer = pil_codec::r#box::Box::open_footer_owned(footer, length)?;
            scope.bind_box(&footer);
            let index = File::open(within(&self.root, &files.index)?)?;
            let index_length = index.metadata()?.len();
            let leaves = if versions[3].is_some() {
                let bytes = bounded(&within(&self.root, &files.leaves)?, 16 << 20)?;
                trie.branches()
                    .select([branch])
                    .leaves()?
                    .read_roots(&bytes, &scope)?
            } else {
                Vec::new()
            };
            let handles = NativeFiles(HashMap::from([(1, data), (2, index)]));
            let reader_files = self.query_storage(
                handles,
                origin.clone(),
                path,
                (footer, length, charge),
                &scope,
                route,
                time.clone(),
            )?;
            let reader = PublishedReader::new(&scope, reader_files, 1, length, crate::replica::MAX_PACK,
                self.memory.clone(), IndexSelection { file: 2, length: index_length, time,
                    hours: Vec::new(), space: storage.space(), leaves })?;
            let binding = Arc::new(cache::Binding {
                reader,
                watch,
                footer_bytes,
                origin,
            });
            if files.versions(&self.root)? == versions {
                self.read_cache
                    .lock()
                    .map_err(|_| "Read cache poisoned")?
                    .insert(branch, trie, versions, binding.clone(), self.memory.limit());
            }
            binding
        };
        Ok(binding.reader.range(from, to)?)
    }
}
