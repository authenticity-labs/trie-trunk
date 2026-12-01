//! Native upload storage. Parsing and Definition authoring remain Seed Ports.
mod dataset;
mod journal;
mod objects;
pub(crate) mod publication;
mod reviewed;
use crate::{Destination, Node, Result};
pub use dataset::DatasetMapping;
use dataset::History;
pub(super) use dataset::Prepared;
use journal::{Action, Description, job_path, write_receipt};

use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::PathBuf,
};

fn event_suffix(
    id: Option<&serde_json::Value>,
    time: u64,
    entropy: &mut impl Read,
) -> Result<[u8; 10]> {
    let mut suffix = [0; 10];
    if let Some(value) = id {
        let uuid = uuid::Uuid::parse_str(value.as_str().ok_or("Expected UUIDv7 event ID")?)?;
        let bytes = uuid.as_bytes();
        if time >= 1 << 48
            || bytes[..6] != time.to_be_bytes()[2..]
            || bytes[6] >> 4 != 7
            || bytes[8] >> 6 != 2
        {
            return Err("Event UUIDv7 does not match its timestamp".into());
        }
        suffix.copy_from_slice(&bytes[6..]);
    } else {
        entropy.read_exact(&mut suffix)?;
        suffix[0] = (suffix[0] & 15) | 0x70;
        suffix[2] = (suffix[2] & 63) | 0x80;
    }
    Ok(suffix)
}

pub(crate) struct Upload {
    root: PathBuf,
    file: File,
    expected: u64,
    received: u64,
    destination: Destination,
    mapping: DatasetMapping,
}
pub(crate) type Uploads = HashMap<String, Upload>;
pub(crate) type Jobs = HashMap<String, std::thread::JoinHandle<Result<serde_json::Value>>>;

impl Node {
    pub fn start_import(self: &std::sync::Arc<Self>, token: String) -> Result<()> {
        self.start_onboarding(token, true)
    }
    pub(crate) fn start_onboarding(
        self: &std::sync::Arc<Self>,
        token: String,
        publish: bool,
    ) -> Result<()> {
        let path = job_path(&self.root, &token)?;
        let mut jobs = self.jobs.lock().map_err(|_| "Import owner poisoned")?;
        jobs.retain(|_, handle| !handle.is_finished());
        if path.join("receipt.json").try_exists()? && !path.join("retry.json").try_exists()? {
            self.outcome(&token, publish)?;
            return Ok(());
        }
        if jobs.contains_key(&token) {
            let action: Action = serde_json::from_reader(File::open(path.join("accepted.json"))?)?;
            if action.publish != publish {
                return Err("Upload already accepted for a different action".into());
            }
            return Ok(());
        }
        if jobs.len() >= 8 {
            return Err("Too many active imports".into());
        }
        let action = self.accept(&token, publish)?;
        let node = self.clone();
        jobs.insert(
            token.clone(),
            std::thread::spawn(move || node.execute_upload(&token, &action)),
        );
        Ok(())
    }

    fn outcome(&self, token: &str, publish: bool) -> Result<serde_json::Value> {
        let state: serde_json::Value = serde_json::from_reader(File::open(
            job_path(&self.root, token)?.join("receipt.json"),
        )?)?;
        if let Some(error) = state["error"].as_str() {
            return Err(error.to_owned().into());
        }
        if state["result"]["action"] != if publish { "import" } else { "sample" } {
            return Err("Different onboarding action".into());
        }
        Ok(state["result"].clone())
    }
    pub fn progress(&self, token: &str) -> Result<serde_json::Value> {
        let path = job_path(&self.root, token)?;
        let mut jobs = self.jobs.lock().map_err(|_| "Import owner poisoned")?;
        if let Some(worker) = jobs.get(token) {
            if !worker.is_finished() {
                return Ok(serde_json::json!({"done":false,"state":"processing"}));
            }
            if let Err(error) = jobs
                .remove(token)
                .unwrap()
                .join()
                .map_err(|_| "Import worker panicked")?
                && !path.join("receipt.json").try_exists()?
                && !path.join("retry.json").try_exists()?
            {
                return Err(error);
            }
        }
        for name in ["retry.json", "receipt.json"] {
            if path.join(name).try_exists()? {
                return Ok(serde_json::from_reader(File::open(path.join(name))?)?);
            }
        }
        let uploads = self.uploads.lock().map_err(|_| "Upload owner poisoned")?;
        if path.join("accepted.json").try_exists()? {
            if uploads.contains_key(token) {
                return Ok(
                    serde_json::json!({"done":true, "state":"interrupted", "retryable":true,
                    "error":"Import interrupted before its receipt could be saved. Resume using this token."}),
                );
            }
            return Ok(serde_json::json!({"done":false,"state":"processing"}));
        }
        let job = uploads.get(token).ok_or("Unknown import token")?;
        Ok(
            serde_json::json!({"done":false,"state":"uploading","received":job.received,"expected":job.expected}),
        )
    }
    pub(crate) fn finish_imports(&self) {
        let jobs = std::mem::take(&mut *self.jobs.lock().expect("Import owner poisoned"));
        for (_, job) in jobs {
            let _ = job.join();
        }
    }
    pub fn upload(
        &self,
        destination: Destination,
        mapping: impl Into<DatasetMapping>,
        bytes: u64,
    ) -> Result<String> {
        if bytes == 0 {
            return Err("Choose a nonempty event file".into());
        }
        let mapping = mapping.into();
        if let DatasetMapping::Reviewed(reviewed) = &mapping {
            reviewed.prepare()?;
        }
        let mut uploads = self.uploads.lock().map_err(|_| "Upload owner poisoned")?;
        if uploads.len() >= 2 {
            return Err("Finish or cancel the active imports first".into());
        }
        let mut random = [0u8; 16];
        File::open("/dev/urandom")?.read_exact(&mut random)?;
        let token = crate::presentation::hex(&random);
        let root = self.root.join(".trunk").join(format!("import-{token}"));
        fs::create_dir(&root)?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(root.join("source"))?;
        let meta = Description {
            expected: bytes,
            destination,
            mapping,
        };
        file.sync_all()?;
        crate::ingress::atomic(&root.join("upload.json"), &serde_json::to_vec(&meta)?)?;
        crate::sync_directory(root.parent().unwrap())?;
        uploads.insert(
            token.clone(),
            Upload {
                root,
                file,
                expected: bytes,
                received: 0,
                destination: meta.destination,
                mapping: meta.mapping,
            },
        );
        Ok(token)
    }
    pub fn append(&self, token: &str, offset: u64, bytes: &[u8]) -> Result<u64> {
        if bytes.is_empty() || bytes.len() > 256 << 10 {
            return Err("Upload chunk must contain 1–262144 bytes".into());
        }
        let mut uploads = self.uploads.lock().map_err(|_| "Upload owner poisoned")?;
        let job = uploads.get_mut(token).ok_or("Upload is not active")?;
        if job.root.join("accepted.json").try_exists()? {
            return Err("Upload already accepted".into());
        }
        let end = offset
            .checked_add(bytes.len() as u64)
            .ok_or("Upload offset overflow")?;
        if offset > job.received || end > job.expected {
            return Err("Upload extent does not match the source file".into());
        }
        job.file.seek(SeekFrom::Start(offset))?;
        let overlap = (job.received - offset).min(bytes.len() as u64) as usize;
        if overlap > 0 {
            let mut prior = vec![0; overlap];
            job.file.read_exact(&mut prior)?;
            if prior != bytes[..overlap] {
                return Err("Retry differs from the stored source".into());
            }
        }
        job.file.write_all(&bytes[overlap..])?;
        job.file.sync_data()?;
        job.received = job.received.max(end);
        Ok(job.received)
    }
    pub fn cancel(&self, token: &str) -> Result<()> {
        let path = job_path(&self.root, token)?;
        let mut uploads = self.uploads.lock().map_err(|_| "Upload owner poisoned")?;
        if path.join("accepted.json").try_exists()? || path.join("receipt.json").try_exists()? {
            return Ok(());
        }
        if uploads.contains_key(token) {
            fs::remove_dir_all(&path)?;
            uploads.remove(token);
            crate::sync_directory(path.parent().unwrap())?;
        }
        Ok(())
    }
    fn finish_upload(&self, token: &str, publish: bool) -> Result<serde_json::Value> {
        let path = job_path(&self.root, token)?;
        if path.join("receipt.json").try_exists()? && !path.join("retry.json").try_exists()? {
            return self.outcome(token, publish);
        }
        let action = self.accept(token, publish)?;
        self.execute_upload(token, &action)
    }
    pub fn sample(&self, token: &str) -> Result<serde_json::Value> {
        self.finish_upload(token, false)
    }
    pub fn import(&self, token: &str) -> Result<serde_json::Value> {
        self.finish_upload(token, true)
    }

    /// Small samples from the Definition editor use the same source preparation as streamed imports.
    pub(super) fn prepare_draft_sample(
        &self,
        target: &crate::RegistrationTarget,
        body: &[u8],
    ) -> Result<dataset::Prepared> {
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Sample {
            source: String,
            mapping: DatasetMapping,
        }
        let sample: Sample = serde_json::from_slice(body)
            .map_err(|e| crate::registration::invalid(e.to_string()))?;
        if sample.source.len() > 1 << 20 {
            return Err(crate::registration::invalid("Draft samples are limited to 1 MiB").into());
        }
        let dest = Destination {
            cache: target.cache.clone(),
            service: target.service.clone(),
            resource: target.resource.clone(),
            resource_type: target.resource_type.clone(),
            file: format!("{}.rx", target.resource_type),
        };
        let scratch = tempfile::tempdir_in(self.root.join(".trunk"))?;
        let size = sample.source.len() as u64;
        let mut job = Upload {
            root: scratch.path().into(),
            file: File::create(scratch.path().join("source"))?,
            mapping: sample.mapping,
            destination: dest,
            expected: size,
            received: size,
        };
        job.file.write_all(sample.source.as_bytes())?;
        let mut history = History::new(&job.root, false, crate::ingress::now());
        let draft_registry = trie_trunk_taxonomy::Trunk::new(&target.cache)?;
        job.prepare(&draft_registry, &mut history).map_err(|e| {
            if e.is::<std::io::Error>() {
                e
            } else {
                crate::registration::invalid(e.to_string()).into()
            }
        })
    }

    fn onboard(&self, job: &Upload, token: &str, action: &Action) -> Result<serde_json::Value> {
        let work = job.root.join("work");
        let mut history = History::new(&work, action.publish, action.clock);
        let registry = self.trie();
        let Prepared { rx, profile } = job.prepare(&registry, &mut history)?;
        let source = format!(
            "{}/{}/{}/{}",
            job.destination.cache,
            job.destination.service,
            job.destination.resource,
            job.destination.resource_type
        );
        let mut request = job.destination.request();
        request.set_sample(&profile)?;
        let mut runtime = self.runtime.lock().map_err(|_| "Native writer poisoned")?;
        if matches!(job.mapping, DatasetMapping::Objects(_))
            && registry.bytes() != self.trie().bytes()
        {
            return Err(
                "Registry changed during object onboarding. Retry with the current registry".into(),
            );
        }
        let current = self.trie();
        for resource in current.definitions()?.resources() {
            if current.route(resource.branch)?.source()? == source {
                return Err("Dataset onboarding requires a new branch".into());
            }
        }
        let document = data_seeds::doc::read(rx.as_slice())?;
        let enums: Vec<_> = document.definitions().iter().flat_map(|member| {
            member.fields.iter().filter(|f| f.base_kind()[0] == pil_codec::authoring_language::language::ENUM)
                .map(|f| serde_json::json!({"definition":member.header.rx_name,"field":f.name,"size":f.size,"literals":f.values.len()}))
        }).collect();
        let receipt = serde_json::json!({"token":token, "action":if action.publish {"import"} else {"sample"},
            "source":source,"count":history.count,"sampled_records":profile.records,
            "from":history.first,"to":history.last+1,"durable":true,"accepted_at_ms":action.clock,"statistics":profile,"enums":enums});
        self.install_import(job, token, history, &request, &rx, receipt, &mut runtime)
    }
}
#[cfg(test)]
pub(crate) fn crash_at(point: &str) {
    if std::env::var("TRUNK_TEST_IMPORT_CRASH").as_deref() == Ok(point) {
        std::process::exit(73);
    }
}

#[cfg(test)]
mod tests;
