//! First publication of a sparse Beds directory. Only promote the staged
//! directory after its registry, Definitions, sealed indexes and BOX footers agree.
use super::{Client, endpoint, matches_route, resource_url, single};
use crate::{Node, Result, Storage};
use axum::http::Uri;
use data_seeds::{TIME_HEADER_BYTES, TIME_HOUR_MS, TimeTrie, registration::Trunk};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::{Read, Seek, SeekFrom, Write},
    path::{Component, Path, PathBuf},
    sync::Arc,
};
use trie_trunk_taxonomy::{catalog::File as Entry, registration::Route};

const METADATA_LIMIT: usize = 16 << 20;
type Response = ureq::http::Response<ureq::Body>;

struct Peer {
    client: Client,
    origin: Uri,
}
impl Peer {
    fn get(&self, path: &str, operation: &str, route: Option<&Route>) -> Result<Response> {
        let mut req = self
            .client
            .agent()
            .get(resource_url(&self.origin, path, operation))
            .config()
            .timeout_global(Some(std::time::Duration::from_secs(120)))
            .build();
        if let Some(key) = self.client.bearer(&self.origin) {
            req = req.header("Authorization", key);
        }
        if let Some(route) = route {
            req = req
                .header("Trunk-Branch", route.branch.to_string())
                .header("Definition-Version", &route.digest);
        }
        let response = req
            .call()
            .map_err(|e| format!("Reading {path}/{operation}: {e}"))?;
        if response.status().as_u16() != 200 {
            return Err(format!("Incomplete origin response for {path}/{operation}").into());
        }
        Ok(response)
    }
}
fn bytes(mut response: Response) -> Result<Vec<u8>> {
    Ok(response
        .body_mut()
        .with_config()
        .limit(METADATA_LIMIT as u64)
        .read_to_vec()?)
}
fn destination(root: &Path, relative: &str) -> Result<PathBuf> {
    let relative = Path::new(relative);
    if relative
        .components()
        .any(|c| !matches!(c, Component::Normal(_)))
        || relative.as_os_str().is_empty()
    {
        return Err("Invalid registry file path".into());
    }
    let path = root.join(relative);
    fs::create_dir_all(path.parent().ok_or("Missing metadata directory")?)?;
    Ok(path)
}
fn store(root: &Path, path: &str, bytes: &[u8]) -> Result<()> {
    crate::write_new(&destination(root, path)?, bytes)?;
    Ok(())
}
fn header_number(response: &Response, name: &str) -> Result<u64> {
    Ok(single(response.headers(), name)
        .ok_or_else(|| format!("Missing {name}"))?
        .parse()?)
}

impl Node {
    /// Initialize a fresh directory from one origin. A restart can reuse the
    /// published snapshot offline, including all PACs already collected.
    pub fn bootstrap_beds(root: &Path, cache: &str, url: &str, token: Option<&str>) -> Result<()> {
        if cache.is_empty() || cache.starts_with('.') || cache.contains(['/', '\\', '\0']) {
            return Err("Invalid replica cache".into());
        }
        let mut peer = Peer {
            client: Client::default(),
            origin: endpoint(url)?,
        };
        if let Some(token) = token {
            peer.client.authorize(url, token)?;
        }
        let parent = root
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        if root.join(".trunk/node.json").try_exists()? {
            let policy =
                crate::policy::document(&crate::policy::path(root, &[cache.to_owned()])?)?.1;
            if policy["policy"]["replication"]["origin"].as_str() != Some(url) {
                return Err(
                    "Existing node is not configured for this replica origin and cache".into(),
                );
            }
            return Ok(());
        }
        if root.try_exists()? && fs::read_dir(root)?.next().is_some() {
            return Err("Bootstrap requires an empty node directory".into());
        }
        let stage = tempfile::Builder::new()
            .prefix(".trunk-replica-")
            .tempdir_in(parent)?;
        let dir = stage.path().join("node");
        drop(Node::install_with(&dir, "Beds", Storage::Browse)?);
        if let Err(error) = peer.populate(&dir, cache) {
            // Serving the first provisional day may register its context.
            // Retry only when the origin actually published a different registry.
            if !error.is::<RegistryChanged>() {
                return Err(error);
            }
            fs::remove_dir_all(&dir)?;
            drop(Node::install_with(&dir, "Beds", Storage::Browse)?);
            peer.populate(&dir, cache)?;
        }
        let config = crate::policy::path(&dir, &[cache.to_owned()])?;
        let policy = serde_json::json!({"version":1,"policy":{"replication":{"origin":url}}});
        crate::policy::save(&config, crate::policy::encode(&policy)?.as_bytes())?;
        drop(Node::open(&dir)?);
        sync_tree(&dir)?;
        fs::rename(&dir, root)?;
        crate::sync_directory(parent)?;
        Ok(())
    }
}
fn sync_tree(dir: &Path) -> Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            sync_tree(&entry.path())?;
        }
    }
    Ok(crate::sync_directory(dir)?)
}

#[derive(Deserialize)]
struct Inventory {
    scope: String,
    files: Vec<Entry>,
}

#[derive(Debug)]
struct RegistryChanged;
impl std::fmt::Display for RegistryChanged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Origin registry changed during bootstrap")
    }
}
impl std::error::Error for RegistryChanged {}

impl Peer {
    fn populate(&self, root: &Path, cache: &str) -> Result<()> {
        let inventory_bytes = bytes(self.get(cache, "registries?kind=inventory", None)?)?;
        let inventory: Inventory = serde_json::from_value(pil_codec::json_view::data_json(
            pil_codec::object::decode_value(&inventory_bytes)?,
        )?)?;
        if inventory.scope != cache {
            return Err("Unexpected replication cache".into());
        }
        let raw = bytes(self.get(cache, "registries?kind=taxonomy", None)?)?;
        let mut trunk = Trunk::open(raw.clone())?;
        let mut catalog = trunk.trie().catalog(cache)?;
        catalog.files_present(&inventory.files)?;
        let taxonomy = catalog
            .files
            .iter()
            .find(|f| f.kind == "taxonomy")
            .ok_or("Missing taxonomy")?;
        verify(taxonomy, &raw)?;
        // Branch IDs refer to this exact taxonomy. Its registered RX bundles
        // must all be available when the node subsequently opens the directory.
        let artifacts = trunk.trie().definitions()?.artifacts().clone();
        for (name, artifact) in artifacts {
            let query = form_urlencoded::Serializer::new(String::new())
                .append_pair("file", &name)
                .finish();
            let rx = bytes(self.get(cache, &format!("definitions?{query}"), None)?)?;
            if !artifact.matches(&rx) {
                return Err(format!("Definition changed: {name}").into());
            }
            trunk.prescribe_file(&name, &rx)?;
            store(root, &format!("definitions/{name}"), &rx)?;
        }
        let mut changed = false;
        for item in &catalog.files {
            match item.kind.as_str() {
                "state" => {
                    let branch = item.branch_id.ok_or("Missing state branch")?;
                    let route = trunk.trie().route(branch)?;
                    let raw =
                        bytes(self.get(&route.storage()?.directory, "leaves", Some(&route))?)?;
                    verify(item, &raw)?;
                    trunk
                        .trie()
                        .branches()
                        .select([branch])
                        .leaves()?
                        .definitions(&raw)?;
                    store(root, &item.path, &raw)?;
                }
                "time" => {
                    if let Err(error) = self.sealed(root, &trunk, item, &catalog.files) {
                        if !error.is::<RegistryChanged>() {
                            return Err(error);
                        }
                        changed = true;
                    }
                }
                _ => {}
            }
        }
        if changed {
            return Err(RegistryChanged.into());
        }
        if inventory_bytes != bytes(self.get(cache, "registries?kind=inventory", None)?)? {
            return Err(
                "Origin inventory changed during bootstrap. Retry to collect the new snapshot."
                    .into(),
            );
        }
        crate::ingress::atomic(&root.join("trunk.trie"), &raw)
    }

    fn sealed(&self, root: &Path, trunk: &Trunk, item: &Entry, files: &[Entry]) -> Result<()> {
        let branch = item.branch_id.ok_or("Missing timeline branch")?;
        let route = trunk.trie().route(branch)?;
        let source = route.source()?;
        let probe = self.get(
            &source,
            &format!("timelines?range=0,{TIME_HOUR_MS}"),
            Some(&route),
        )?;
        let length = header_number(&probe, "trunk-beds-length")?;
        let count = header_number(&probe, "trunk-beds-packs")?;
        let header = bytes(probe)?;
        let size = usize::try_from(item.size)?;
        if !(TIME_HEADER_BYTES..=METADATA_LIMIT).contains(&size) || header.len() < TIME_HEADER_BYTES
        {
            return Err("Invalid origin timeline extent".into());
        }
        let mut blank = vec![0; size];
        blank[..TIME_HEADER_BYTES].copy_from_slice(&header[..TIME_HEADER_BYTES]);
        let layout = TimeTrie::open(Arc::new(blank))?;
        let h = layout.header();
        let generation = crate::presentation::hex(&h.generation);
        let mut raw = layout.bytes().to_vec();
        let mut start = h.first;
        while start < h.sealed {
            let end = h
                .sealed
                .min(start + crate::http::MAX_TIMELINE_HOURS * TIME_HOUR_MS);
            let response = self.get(
                &source,
                &format!("timelines?range={start},{end}"),
                Some(&route),
            )?;
            if !matches_route(response.headers(), &route, &generation)
                || header_number(&response, "trunk-beds-length")? != length
                || header_number(&response, "trunk-beds-packs")? != count
            {
                return Err("Origin timeline changed during bootstrap".into());
            }
            let data = bytes(response)?;
            if data.get(..TIME_HEADER_BYTES) != Some(&raw[..TIME_HEADER_BYTES]) {
                return Err("Origin time header changed".into());
            }
            let mut rest = &data[TIME_HEADER_BYTES..];
            for span in layout.spans(start, end)? {
                rest.read_exact(&mut raw[span])?;
            }
            if !rest.is_empty() {
                return Err("Unexpected timeline bytes".into());
            }
            start = end;
        }
        let time = TimeTrie::open(Arc::new(raw))?;
        let prefix = item
            .path
            .strip_suffix(".time")
            .ok_or("Invalid timeline path")?;
        let beds = trunk
            .trie()
            .branches()
            .select([branch])
            .packs()?
            .reconstruct(length, count)?;
        let mut output = fs::File::create_new(destination(root, &format!("{prefix}.beds"))?)?;
        output.seek(SeekFrom::Start(
            length
                .checked_sub(beds.footer().len() as u64)
                .ok_or("Invalid Beds extent")?,
        ))?;
        output.write_all(beds.footer())?;
        output.sync_all()?;
        let index_path = format!("{prefix}.indx");
        let width = data_seeds::HourIndex::ROW_BYTES as u64;
        let index_len = h.tail.checked_mul(width).ok_or("Index length overflow")?;
        if files
            .iter()
            .find(|e| e.path == index_path)
            .map_or(0, |e| e.size)
            != index_len
        {
            return Err("Origin index and time trie disagree".into());
        }
        let mut index = fs::File::create_new(destination(root, &index_path)?)?;
        if let Some(window) = time.occupied()? {
            let first = time
                .leaf(window.start)?
                .ok_or("Missing occupied hour")?
                .start;
            let response = self.get(
                &source,
                &format!("indexes?generation={generation}&rows={first},{}", h.tail),
                Some(&route),
            )?;
            let offset = first.checked_mul(width).ok_or("Index offset overflow")?;
            let expected = index_len.checked_sub(offset).ok_or("Invalid index range")?;
            if !matches_route(response.headers(), &route, &generation)
                || header_number(&response, "content-length")? != expected
            {
                return Err("Origin returned a different index extent".into());
            }
            index.seek(SeekFrom::Start(offset))?;
            let mut body = response
                .into_body()
                .into_with_config()
                .limit(expected.saturating_add(1))
                .reader();
            if std::io::copy(&mut body, &mut index)? != expected {
                return Err("Incomplete origin index".into());
            }
        }
        index.sync_all()?;
        self.summaries(root, prefix, trunk, &route, &time)?;
        store(root, &item.path, time.bytes())
    }
    fn summaries(
        &self,
        root: &Path,
        prefix: &str,
        trunk: &Trunk,
        route: &Route,
        time: &TimeTrie,
    ) -> Result<()> {
        use data_seeds::summaries::{SUMMARY_DAY_MS, SummaryBoxReader, SummaryReader};
        use trunk_uuid_index::positional::FileExt;
        let h = time.header();
        let generation = crate::presentation::hex(&h.generation);
        let source = route.source()?;
        let response = self.get(&source, "summaries?format=box", Some(route))?;
        let len = header_number(&response, "content-length")?;
        if !matches_route(response.headers(), route, &generation)
            || header_number(&response, "trunk-sealed-through")? != h.sealed
        {
            return Err("Origin summary and timeline publications differ".into());
        }
        let path = destination(root, &format!("{prefix}.summ"))?;
        let mut file = fs::File::options()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)?;
        let mut body = response
            .into_body()
            .into_with_config()
            .limit(len.saturating_add(1))
            .reader();
        if std::io::copy(&mut body, &mut file)? != len {
            return Err("Incomplete summary BOX".into());
        }
        file.sync_all()?;
        let budget = data_seeds::MemoryBudget::new(METADATA_LIMIT);
        let (footer, length, _lease) = crate::ingress::footer(&path, &budget)?;
        let index = SummaryBoxReader::open_footer_owned(footer, length)?;
        let calendar = time.summary_calendar()?;
        let first = calendar.day(h.first)?.start;
        if h.first == h.sealed {
            return Ok(());
        }
        let registry = format!("\"{:x}\"", Sha256::digest(trunk.trie().bytes()));
        for (i, day) in (first..h.sealed)
            .step_by(SUMMARY_DAY_MS as usize)
            .enumerate()
        {
            let end = day + SUMMARY_DAY_MS;
            let payload = if i < index.len() {
                let range = index.storage_range(i)?;
                let size = usize::try_from(range.end - range.start)?;
                let _lease = budget.reserve(size)?;
                let mut raw = vec![0; size];
                file.read_exact_at(&mut raw, range.start)?;
                raw
            } else {
                if end <= h.sealed {
                    return Err("Missing sealed summary day".into());
                }
                let response = self.get(
                    &source,
                    &format!("summaries?range={day},{end}"),
                    Some(route),
                )?;
                if single(response.headers(), "trunk-registry") != Some(registry.as_str()) {
                    return Err(RegistryChanged.into());
                }
                if !matches_route(response.headers(), route, &generation) {
                    return Err("Origin summary generation changed".into());
                }
                let raw = bytes(response)?;
                // Provisional PACs cannot be persisted as sealed BOX children.
                store(root, &format!("{prefix}.{day}.summ.live"), &raw)?;
                raw
            };
            let reader = SummaryReader::registered(trunk, route.branch, payload, day)?;
            if i < index.len() && !reader.sealed() {
                return Err("Incomplete sealed summary day".into());
            }
            let counts = reader.hour_counts()?;
            for hour in (day.max(h.first)..end.min(h.sealed)).step_by(TIME_HOUR_MS as usize) {
                let actual = counts
                    .iter()
                    .find(|(at, _)| *at == hour)
                    .map(|(_, count)| *count);
                let expected = time.leaf(hour)?.ok_or("Missing timeline hour")?.count;
                if actual != Some(expected) {
                    return Err(format!("Summary count disagrees with timeline at {hour}").into());
                }
            }
        }
        Ok(())
    }
}
fn verify(entry: &Entry, data: &[u8]) -> Result<()> {
    if entry.size != data.len() as u64
        || entry.digest.as_deref() != Some(&format!("{:x}", Sha256::digest(data)))
    {
        return Err(format!("Origin metadata changed: {}", entry.path).into());
    }
    Ok(())
}
