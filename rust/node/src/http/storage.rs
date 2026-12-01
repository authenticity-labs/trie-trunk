//! Attribute physical bytes and per-hour writer samples to registered branches.
use super::{Api, Failure, bad, work};
use crate::{Node, Result};
use axum::{
    Json,
    extract::{RawQuery, State},
};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs, io,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

pub(super) type Scope = Vec<String>;
#[derive(Default, Serialize)]
#[serde(rename_all = "camelCase")]
struct Usage {
    allocated: u64,
    logical: u64,
    own_allocated: u64,
    own_logical: u64,
    files: u64,
}
pub(super) fn scopes(node: &Node, cache: &str) -> Result<BTreeSet<Scope>> {
    Ok(inventory(node, cache)?.0)
}
type Owners = BTreeMap<PathBuf, (Scope, u16)>;
fn inventory(node: &Node, cache: &str) -> Result<(BTreeSet<Scope>, Owners)> {
    let trie = node.trie();
    let mut scopes = BTreeSet::from([vec![], vec![cache.to_owned()]]);
    let mut owners = Owners::new();
    for resource in trie.definitions()?.resources() {
        let route = trie.route(resource.branch)?;
        if route.cache != cache {
            continue;
        }
        let scope: Scope = route.source()?.split('/').map(str::to_owned).collect();
        for depth in 2..=scope.len() {
            scopes.insert(scope[..depth].to_vec());
        }
        let paths = route.storage()?;
        let base = node.root().join(paths.directory).join(paths.stem);
        owners.entry(base).or_insert((scope, resource.branch));
    }
    Ok((scopes, owners))
}

pub(super) fn files(
    dir: &Path,
    visit: &mut impl FnMut(&Path, &fs::Metadata) -> Result<()>,
) -> Result<()> {
    let mut dirs = vec![dir.to_owned()];
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(dir)? {
            let path = entry?.path();
            let meta = match path.symlink_metadata() {
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                other => other?,
            };
            if meta.is_dir() {
                dirs.push(path);
            } else if meta.is_file() {
                visit(&path, &meta)?;
            }
        }
    }
    Ok(())
}
fn snapshot(node: &Node, cache: &str) -> Result<Value> {
    let (scopes, owners) = inventory(node, cache)?;
    let mut rows: BTreeMap<Scope, Usage> =
        scopes.into_iter().map(|s| (s, Usage::default())).collect();
    let mut hours = BTreeMap::new();
    let mut weights = BTreeMap::new();
    for (scope, id) in owners.values() {
        for (hour, count, bytes) in node.storage_usage(*id)? {
            let sample = hours.entry((hour, scope)).or_insert((0u64, 0u64));
            sample.0 += count;
            sample.1 += bytes;
            *weights.entry(scope).or_insert(0u64) += bytes;
        }
    }
    let mut shared = 0;
    let base = node.root().join(cache);
    if base.try_exists()? {
        files(&base, &mut |path, meta| {
            let mut scope = vec![cache.to_owned()];
            let parts: Scope = path
                .strip_prefix(node.root())?
                .iter()
                .take(3)
                .map(|p| p.to_string_lossy().into_owned())
                .collect();
            if rows.contains_key(&parts) {
                scope = parts;
            }
            let mut stem = path.to_owned();
            while stem.extension().is_some() {
                stem.set_extension("");
                if let Some((found, _)) = owners.get(&stem) {
                    scope.clone_from(found);
                    break;
                }
            }
            let bytes = meta.blocks() * 512;
            for depth in 0..=scope.len() {
                let row = rows
                    .get_mut(&scope[..depth])
                    .ok_or("Unregistered storage owner")?;
                row.allocated += bytes;
                row.logical += meta.len();
                row.files += 1;
                if depth == scope.len() {
                    row.own_allocated += bytes;
                    row.own_logical += meta.len();
                }
            }
            if scope.len() != 4 {
                shared += bytes;
            }
            Ok(())
        })?;
    }
    let attributed: u64 = weights
        .iter()
        .filter(|(_, weight)| **weight > 0)
        .map(|(path, _)| rows[*path].allocated)
        .sum();
    let samples: Vec<_> = hours
        .into_iter()
        .map(|((hour, path), (events, bytes))| {
            let weight = weights[path];
            let bytes = if weight == 0 {
                0.0
            } else {
                bytes as f64 * rows[path].allocated as f64 / weight as f64
            };
            json!({ "path":path,"hour":hour,"bytes":bytes,"events":events})
        })
        .collect();
    let root = &rows[&[][..]];
    let (logical, allocated) = (root.logical, root.allocated);
    let kinds = ["trunk", "cache", "service", "resource", "branch"];
    let nodes: Vec<_> = rows
        .into_iter()
        .map(|(path, row)| {
            let mut item = serde_json::to_value(row).expect("integer fields");
            item["kind"] = json!(kinds[path.len()]);
            item["path"] = json!(path);
            item
        })
        .collect();
    Ok(
        json!({"nodes":nodes,"samples":samples,"captured":crate::ingress::now(),"logical":logical,"allocated":allocated,"shared":shared,"unattributed":allocated-attributed}),
    )
}
pub(super) async fn storage(
    State(api): State<Api>,
    RawQuery(query): RawQuery,
) -> std::result::Result<Json<Value>, Failure> {
    if query.is_some() {
        return Err(bad("Unexpected storage parameters"));
    }
    work(move || snapshot(&api.node, &api.cache))
        .await
        .map(Json)
}
