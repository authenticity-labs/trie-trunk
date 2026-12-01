//! An acknowledged upload keeps its source and reviewed mapping until its
//! outcome is durable. Only the disposable work directory is rebuilt on replay.
use super::*;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::path::Path;

#[derive(Serialize, Deserialize)]
pub(super) struct Description {
    pub expected: u64,
    pub destination: Destination,
    pub mapping: DatasetMapping,
}

#[derive(Serialize, Deserialize)]
pub(super) struct Action {
    pub publish: bool,
    pub clock: u64,
}

pub(super) fn job_path(root: &Path, token: &str) -> Result<PathBuf> {
    if token.len() != 32
        || !token
            .bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
    {
        return Err("Invalid import token".into());
    }
    Ok(root.join(".trunk").join(format!("import-{token}")))
}

pub(super) fn write_receipt(job: &Path, result: &Value) -> Result<()> {
    crate::ingress::atomic(
        &job.join("receipt.json"),
        &serde_json::to_vec(&json!({"done":true,"result":result}))?,
    )
}

fn clean_work(job: &Path) -> Result<()> {
    let work = job.join("work");
    if work.try_exists()? {
        fs::remove_dir_all(work)?;
    }
    Ok(())
}

pub(super) fn completed(job: &Path) -> Result<()> {
    clean_work(job)?;
    for name in ["source", "upload.json", "accepted.json", "retry.json"] {
        let path = job.join(name);
        if path.try_exists()? {
            fs::remove_file(path)?;
        }
    }
    crate::sync_directory(job)?;
    Ok(())
}

impl Upload {
    pub(super) fn open(job: PathBuf) -> Result<Self> {
        let meta: Description = serde_json::from_reader(File::open(job.join("upload.json"))?)?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(job.join("source"))?;
        let received = file.metadata()?.len();
        if received > meta.expected {
            return Err("Upload length exceeds its declaration".into());
        }
        Ok(Self {
            root: job,
            file,
            received,
            expected: meta.expected,
            mapping: meta.mapping,
            destination: meta.destination,
        })
    }
}

impl Node {
    pub(crate) fn recover_uploads(&self) -> Result<()> {
        for entry in fs::read_dir(self.root.join(".trunk"))? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(token) = name.to_str().and_then(|s| s.strip_prefix("import-")) else {
                continue;
            };
            if !entry.file_type()?.is_dir() {
                continue;
            }
            let Ok(path) = job_path(&self.root, token) else {
                continue;
            };
            if path.join("receipt.json").try_exists()? {
                if path.join("work").try_exists()?
                    || path.join("upload.json").try_exists()?
                    || path.join("accepted.json").try_exists()?
                    || path.join("retry.json").try_exists()?
                {
                    completed(&path)?;
                }
                continue;
            }
            if !path.join("upload.json").try_exists()? {
                // Creation never returned a token.
                fs::remove_dir_all(&path)?;
                continue;
            }
            let upload = Upload::open(path.clone())?;
            self.uploads
                .lock()
                .map_err(|_| "Upload owner poisoned")?
                .insert(token.into(), upload);
            if path.join("accepted.json").try_exists()? {
                let action: Action =
                    serde_json::from_reader(File::open(path.join("accepted.json"))?)?;
                if let Err(e) = self.execute_upload(token, &action) {
                    if !path.join("receipt.json").try_exists()?
                        && !path.join("retry.json").try_exists()?
                    {
                        return Err(e);
                    }
                }
            }
        }
        Ok(())
    }

    pub(super) fn accept(&self, token: &str, publish: bool) -> Result<Action> {
        let uploads = self.uploads.lock().map_err(|_| "Upload owner poisoned")?;
        let upload = uploads.get(token).ok_or("Upload is not active")?;
        if upload.received != upload.expected {
            return Err("Upload is incomplete".into());
        }
        let path = upload.root.join("accepted.json");
        if path.try_exists()? {
            let action: Action = serde_json::from_reader(File::open(path)?)?;
            if action.publish != publish {
                return Err("Upload already accepted for a different action".into());
            }
            let retry = upload.root.join("retry.json");
            if retry.try_exists()? {
                fs::remove_file(retry)?;
            }
            return Ok(action);
        }
        let action = Action {
            publish,
            clock: crate::ingress::now(),
        };
        crate::ingress::atomic(&path, &serde_json::to_vec(&action)?)?;
        #[cfg(test)]
        super::crash_at("accepted");
        Ok(action)
    }

    pub(super) fn execute_upload(&self, token: &str, action: &Action) -> Result<Value> {
        let job = self
            .uploads
            .lock()
            .map_err(|_| "Upload owner poisoned")?
            .remove(token)
            .ok_or("Upload already running")?;
        let result = (|| {
            if let Some(receipt) = self.resume_publication(token)? {
                return Ok(receipt);
            }
            if job.root.join("receipt.json").try_exists()? {
                return self.outcome(token, action.publish);
            }
            clean_work(&job.root)?;
            fs::create_dir(job.root.join("work"))?;
            self.onboard(&job, token, action)
        })();
        if let Err(error) = &result {
            // Validation is terminal once its receipt is durable. Storage failures
            // retain the complete source and accepted action for the next attempt.
            if !error.is::<std::io::Error>() && publication::guard(&self.root).is_ok() {
                let receipt = serde_json::to_vec(&json!({"done":true,"error":error.to_string()}))?;
                if crate::ingress::atomic(&job.root.join("receipt.json"), &receipt).is_ok() {
                    completed(&job.root)?;
                    return result;
                }
            }
            let retry = job.root.join("retry.json");
            self.uploads
                .lock()
                .map_err(|_| "Upload owner poisoned")?
                .insert(token.into(), job);
            let state = json!({"done":true,"state":"interrupted","retryable":true,"error":error.to_string()});
            crate::ingress::atomic(&retry, &serde_json::to_vec(&state)?)?;
            return result;
        }
        completed(&job.root)?;
        result
    }
}
