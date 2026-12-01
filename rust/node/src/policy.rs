//! Hierarchical node settings, shared by SQL sessions and administration.
pub(crate) mod concurrency;
use crate::{Node, Result, publication::FileVersion};
use serde_json::{Map, Value, json};
use std::{
    collections::HashMap,
    fs,
    io::{self, ErrorKind},
    path::{Path, PathBuf},
};

pub(crate) fn path(root: &Path, scope: &[String]) -> Result<PathBuf> {
    let mut path = root.to_owned();
    for part in scope {
        validate_part(part)?;
        path.push(part);
        reject_symlink(&path)?;
    }
    path.push(format!(
        "{}.conf",
        scope.last().map(String::as_str).unwrap_or("trunk")
    ));
    reject_symlink(&path)?;
    Ok(path)
}
fn validate_part(part: &str) -> Result<()> {
    if part.is_empty() || part == "." || part == ".." || part.contains(['/', '\\', '\0']) {
        return Err("Invalid configuration scope".into());
    }
    Ok(())
}

fn reject_symlink(path: &Path) -> Result<()> {
    match path.symlink_metadata() {
        Ok(meta) if meta.is_symlink() => Err("Configuration path contains a symbolic link".into()),
        Err(e) if e.kind() != ErrorKind::NotFound => Err(e.into()),
        _ => Ok(()),
    }
}
pub(crate) fn document(path: &Path) -> Result<(Vec<u8>, Value)> {
    let raw = match crate::read::bounded(path, 1 << 20) {
        Err(e)
            if e.downcast_ref::<io::Error>()
                .is_some_and(|e| e.kind() == ErrorKind::NotFound) =>
        {
            return Ok((vec![], json!({"version":1})));
        }
        other => other?,
    };
    let doc: Value = toml::from_str(std::str::from_utf8(&raw)?)?;
    if doc["version"] != 1 {
        return Err("Unsupported configuration version".into());
    }
    Ok((raw, doc))
}
/// Convert through TOML's native scalar types. The JSON serializer can otherwise
/// emit arbitrary-precision numbers as private metadata tables.
pub(crate) fn encode(doc: &Value) -> Result<String> {
    let table: toml::Table = serde_json::from_value(doc.clone())?;
    Ok(toml::to_string(&table)?)
}
pub(crate) fn save(path: &Path, raw: &[u8]) -> Result<()> {
    if raw.len() > 1 << 20 {
        return Err("Configuration exceeds 1 MiB".into());
    }
    fs::create_dir_all(path.parent().ok_or("Missing configuration directory")?)?;
    crate::ingress::atomic(path, raw)
}
pub(crate) fn flat(value: &Value) -> Map<String, Value> {
    fn add(out: &mut Map<String, Value>, prefix: &str, value: &Value) {
        if let Some(map) = value.as_object() {
            for (key, v) in map {
                let full = if prefix.is_empty() {
                    key.clone()
                } else {
                    format!("{prefix}.{key}")
                };
                add(out, &full, v)
            }
        } else if !prefix.is_empty() {
            out.insert(prefix.into(), value.clone());
        }
    }
    let mut map = Map::new();
    add(&mut map, "", value);
    map
}
/// Cache the flattened policy for the most recently used scope. Verify each
/// ancestor and configuration file on reuse so edits from outside the process
/// follow the same inheritance and symlink rules as API changes.
pub(crate) struct Cached {
    scope: Vec<String>,
    versions: Vec<Option<FileVersion>>,
    effective: Map<String, Value>,
}

fn versions(root: &Path, scope: &[String]) -> Result<Vec<Option<FileVersion>>> {
    let mut directory = root.to_owned();
    let mut result = Vec::with_capacity(scope.len() + 1);
    for (depth, name) in std::iter::once("trunk").chain(scope.iter().map(String::as_str)).enumerate() {
        if depth != 0 {
            validate_part(name)?;
            directory.push(name);
            reject_symlink(&directory)?;
        }
        let path = directory.join(format!("{name}.conf"));
        match path.symlink_metadata() {
            Ok(m) if m.is_symlink() => return Err("Configuration path contains a symbolic link".into()),
            Ok(m) => result.push(Some(FileVersion::at(&path, &m)?)),
            Err(e) if e.kind() == ErrorKind::NotFound => result.push(None),
            Err(e) => return Err(e.into()),
        }
    }
    Ok(result)
}

impl Node {
    pub(crate) fn effective_policy(&self, scope: &[String]) -> Result<Map<String, Value>> {
        let current = versions(self.root(), scope)?;
        {
            let cache = self.policy_cache.lock().map_err(|_| "Policy cache poisoned")?;
            if let Some(entry) = cache.as_ref().filter(|c| c.scope == scope && c.versions == current) {
                return Ok(entry.effective.clone());
            }
        }
        let effective = self.effective_policy_with(scope, None)?;
        if current == versions(self.root(), scope)? {
            *self.policy_cache.lock().map_err(|_| "Policy cache poisoned")? =
                Some(Cached {scope: scope.to_vec(), versions: current, effective: effective.clone()});
        }
        Ok(effective)
    }
    pub(crate) fn effective_policy_with(
        &self,
        scope: &[String],
        last: Option<&Value>,
    ) -> Result<Map<String, Value>> {
        let mut result = Map::new();
        let mut cache = Value::Null;
        for depth in 0..=scope.len() {
            let doc = match last.filter(|_| depth == scope.len()) {
                Some(doc) => doc.clone(),
                None => document(&path(self.root(), &scope[..depth])?)?.1,
            };
            if depth == 1 {
                result.extend(flat(&doc["defaults"]));
                cache = doc.clone();
            }
            if depth == 3 {
                result.extend(flat(
                    &cache["resources"][format!("{}/{}", scope[1], scope[2])],
                ));
            }
            if doc["inherit"] == false {
                result.clear();
            }
            result.extend(flat(&doc["policy"]));
        }
        Ok(result)
    }
    pub fn database_utc_offsets(&self) -> Result<HashMap<String, i8>> {
        let mut offsets = HashMap::new();
        for scope in std::iter::once(vec![]).chain(
            self.trie()
                .source_options(&[], 0)?
                .into_iter()
                .map(|c| vec![c]),
        ) {
            let settings = self.effective_policy(&scope)?;
            let offset = match settings.get("summary_utc_offset_hours") {
                Some(v) => i8::try_from(v.as_i64().ok_or("Invalid UTC offset")?)?,
                None => 0,
            };
            data_seeds::summaries::SummaryCalendar::new(offset)?;
            offsets.insert(scope.into_iter().next().unwrap_or_default(), offset);
        }
        Ok(offsets)
    }
}

pub fn duration(value: &str) -> Option<std::time::Duration> {
    let nanos = data_seeds::cast::duration(value, "ns").ok()?.uint().ok()?;
    Some(std::time::Duration::from_nanos(nanos.try_into().ok()?))
}

#[cfg(test)]
mod cache_tests {
    use super::*;

    #[test]
    fn inherited_policy_tracks_external_changes() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let node = Node::install(&tmp.path().join("node"), "Policy changes")?;
        let scope = vec![String::from("demo"), String::from("alerts")];
        let parent = path(node.root(), &scope[..1])?;
        let value = || -> Result<_> { Ok(node.effective_policy(&scope)?.get("example").cloned()) };
        assert_eq!(value()?, None);
        for setting in ["one", "two"] {
            save(
                &parent,
                format!("version=1\n[policy]\nexample='{setting}'\n").as_bytes(),
            )?;
            assert_eq!(value()?, Some(json!(setting)));
        }
        fs::remove_file(&parent)?;
        assert_eq!(value()?, None);
        std::os::unix::fs::symlink(node.root().join("trunk.conf"), &parent)?;
        assert!(value().is_err());
        Ok(())
    }
}
