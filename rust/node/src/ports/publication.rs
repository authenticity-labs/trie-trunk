//! Prepare with the ordinary Roots writer in a private directory. Only after all
//! hours are durable does the origin install their files and publish the taxonomy.
use super::*;
use crate::{ingress, sync_directory};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::{Component, Path};

#[derive(Serialize, Deserialize)]
struct Publication {
    token: String,
    data: Vec<PathBuf>,
    definitions: Vec<PathBuf>,
    result: Value,
}

fn pending(root: &Path) -> PathBuf {
    root.join(".trunk/import-publication.json")
}

pub(crate) fn guard(root: &Path) -> Result<()> {
    if pending(root).try_exists()? {
        return Err("An import publication requires recovery".into());
    }
    Ok(())
}

fn directory(root: &Path, relative: &Path) -> Result<PathBuf> {
    let mut path = root.to_path_buf();
    for part in relative.components() {
        let Component::Normal(name) = part else {
            return Err("Invalid import directory".into());
        };
        path.push(name);
        if !path.try_exists()? {
            fs::create_dir(&path)?;
            sync_directory(path.parent().unwrap())?;
        }
        if !path.symlink_metadata()?.is_dir() {
            return Err("Invalid import directory".into());
        }
    }
    Ok(path)
}

impl Publication {
    fn install(&self, root: &Path) -> Result<()> {
        let job = job_path(root, &self.token)?;
        let stage = job.join("work/node");
        for relative in &self.data {
            let parent = directory(root, relative.parent().ok_or("Missing import directory")?)?;
            let dest = parent.join(relative.file_name().ok_or("Missing import filename")?);
            let src = stage.join(relative);
            if src.try_exists()? {
                if dest.try_exists()? {
                    return Err(format!("Import file already exists: {}", dest.display()).into());
                }
                fs::rename(&src, &dest)?;
            } else if !dest.try_exists()? {
                return Err("Missing prepared import file".into());
            }
            sync_directory(&parent)?;
            sync_directory(src.parent().unwrap())?;
            #[cfg(test)]
            super::crash_at("install");
        }
        for file in &self.definitions {
            let bytes = crate::read::bounded(&stage.join(file), 16 << 20)?;
            ingress::atomic(&root.join(file), &bytes)?;
        }
        ingress::atomic(
            &root.join("trunk.trie"),
            &fs::read(stage.join("trunk.trie"))?,
        )?;
        #[cfg(test)]
        super::crash_at("registry");
        Ok(())
    }
    fn activate(
        &self,
        node: &Node,
        runtime: &mut ingress::Runtime,
        registry: std::sync::Arc<data_seeds::registration::Trunk>,
    ) -> Result<()> {
        node.activate_registry(registry)?;
        if self.result["action"] == "import" {
            let branch = self.result["branch"]
                .as_u64()
                .ok_or("Missing import branch")?
                .try_into()?;
            runtime.restore_import(node, branch)?;
        }
        self.finish(&node.root)
    }
    fn finish(&self, root: &Path) -> Result<()> {
        write_receipt(&job_path(root, &self.token)?, &self.result)?;
        #[cfg(test)]
        super::crash_at("receipt");
        fs::remove_file(pending(root))?;
        sync_directory(&root.join(".trunk"))?;
        Ok(())
    }
}

pub(crate) fn recover(root: &Path) -> Result<()> {
    if pending(root).try_exists()? {
        let plan: Publication = serde_json::from_reader(File::open(pending(root))?)?;
        plan.install(root)?;
        plan.finish(root)?;
    }
    Ok(())
}

impl Node {
    pub(super) fn resume_publication(&self, token: &str) -> Result<Option<Value>> {
        let path = pending(&self.root);
        if !path.try_exists()? {
            return Ok(None);
        }
        let mut runtime = self.runtime.lock().map_err(|_| "Import writer poisoned")?;
        if !path.try_exists()? {
            return Ok(None);
        }
        let plan: Publication = serde_json::from_reader(File::open(path)?)?;
        if plan.token != token {
            return Err("Another import is completing publication".into());
        }
        plan.install(&self.root)?;
        plan.activate(
            self,
            &mut runtime,
            std::sync::Arc::new(Self::read_registry(&self.root)?),
        )?;
        Ok(Some(plan.result))
    }
    pub(super) fn install_import(
        &self,
        job: &Upload,
        token: &str,
        history: History<'_>,
        request: &data_seeds::registration::Request,
        rx: &[u8],
        mut receipt: Value,
        runtime: &mut ingress::Runtime,
    ) -> Result<Value> {
        guard(&self.root)?;
        let stage_root = job.root.join("work/node");
        let stage = Node::install_scoped(
            &stage_root,
            &self.configuration.name,
            self.configuration.storage,
            self.memory(),
        )?;
        let snapshot = self.trie();
        for file in snapshot.definitions()?.artifacts().keys() {
            let src = crate::read::within(&self.root.join("definitions"), file)?;
            fs::copy(src, stage_root.join("definitions").join(file))?;
        }
        stage.publish_registry(&snapshot, None)?;
        let scope: Vec<_> = [
            &request.cache,
            &request.service,
            &request.resource,
            &request.resource_type,
        ]
        .into_iter()
        .cloned()
        .collect();
        let mut policies = Vec::new();
        for n in 0..=scope.len() {
            let path = crate::policy::path(&self.root, &scope[..n])?;
            if path.try_exists()? {
                let dest = crate::policy::path(&stage_root, &scope[..n])?;
                crate::policy::save(&dest, &crate::policy::document(&path)?.0)?;
                policies.push(dest);
            }
        }
        let branch;
        let mut sealed = 0;
        let mut pending_rows = 0;
        {
            let mut staged = stage.runtime.lock().map_err(|_| "Import writer poisoned")?;
            branch = stage.register_locked(&mut staged, request, rx)?;
            if !history.hours.is_empty() {
                // The reviewed PILs already passed validation. Preserve the source
                // if the storage writer or its memory admission fails.
                (sealed, pending_rows) = staged
                    .import(&stage, branch, history.hours, history.clock)
                    .map_err(std::io::Error::other)?;
                if sealed + pending_rows != history.count {
                    return Err("Import record count mismatch".into());
                }
            }
        }
        receipt["branch"] = branch.into();
        receipt["published_records"] = sealed.into();
        receipt["pending_records"] = pending_rows.into();
        let next = stage.trie();
        let route = next.route(branch)?;
        if ingress::has_retained_data(&self.root, &route)?
            || self.root.join(route.leaf_path()?).try_exists()?
        {
            return Err("Import target already contains data".into());
        }
        let storage = route.storage()?;
        let mut data = Vec::new();
        let dir = stage_root.join(&storage.directory);
        if dir.try_exists()? {
            // Renames must stay on the same volume. Check before recording an
            // intent that every subsequent restart would otherwise fail to install.
            let volume = crate::platform::identity_at(&dir, &dir.metadata()?)?.0;
            let destination = self.root.join(&storage.directory);
            for ancestor in destination.ancestors() {
                if ancestor.try_exists()? {
                    if volume != crate::platform::identity_at(ancestor, &ancestor.metadata()?)?.0 {
                        return Err(
                            "Import staging and the destination must share a filesystem".into()
                        );
                    }
                    break;
                }
            }
            for entry in fs::read_dir(&dir)? {
                let name = entry?.file_name();
                // Only the private writer's datastore, indexes and recovery spools.
                if policies.iter().any(|p| p.starts_with(dir.join(&name))) {
                    continue;
                }
                let relative = Path::new(&storage.directory).join(name);
                if self.root.join(&relative).try_exists()? {
                    return Err("Import target already contains data".into());
                }
                data.push(relative);
            }
        }
        let mut definitions = Vec::new();
        for name in next.definitions()?.artifacts().keys() {
            let rel = Path::new("definitions").join(name);
            if !self.root.join(&rel).try_exists()?
                || fs::read(self.root.join(&rel))? != fs::read(stage_root.join(&rel))?
            {
                definitions.push(rel);
            }
        }
        let registered = stage
            .trunk
            .read()
            .map_err(|_| "Staged registry poisoned")?
            .clone();
        drop(stage);
        for parent in dir.ancestors().take_while(|p| p.starts_with(&job.root)) {
            if parent.try_exists()? {
                sync_directory(parent)?;
            }
        }
        sync_directory(&stage_root.join("definitions"))?;
        let plan = Publication {
            token: token.into(),
            data,
            definitions,
            result: receipt,
        };
        ingress::atomic(&pending(&self.root), &serde_json::to_vec(&plan)?)?;
        #[cfg(test)]
        super::crash_at("prepared");
        plan.install(&self.root)?;
        plan.activate(self, runtime, registered)?;
        Ok(plan.result)
    }
}
