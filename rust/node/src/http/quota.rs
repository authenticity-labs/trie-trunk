//! Scoped capacity reservations. A published journal makes multi-file edits replayable.
use super::{
    Api, Failure, bad,
    configuration::{lease, response, revision, verify},
    storage::{self, Scope},
    unavailable,
};
use crate::{Result, policy};
use axum::{
    body::{Body, to_bytes},
    extract::{RawQuery, State},
    http::{HeaderMap, Method},
    response::Response,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
};
const SAFE: u64 = (1 << 53) - 1;
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Recovery {
    unit: String,
    value: f64,
}
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Allocation {
    #[serde(skip_serializing_if = "Option::is_none")]
    managed: Option<bool>,
    path: Scope,
    #[serde(skip_serializing_if = "Option::is_none")]
    limit_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    recovery: Option<Recovery>,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Group {
    path: Scope,
    resource_type: String,
    managed: bool,
    limit_bytes: u64,
    recovery_percent: f64,
}
#[derive(Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Quotas {
    #[serde(skip_serializing_if = "Option::is_none")]
    managed: Option<bool>,
    pool_bytes: Option<u64>,
    #[serde(default)]
    scopes: Vec<Allocation>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    groups: Vec<Group>,
}
#[derive(Default, Serialize, Deserialize)]
struct Section {
    #[serde(skip_serializing_if = "Option::is_none")]
    managed: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    limit_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    recovery: Option<Recovery>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    groups: Vec<StoredGroup>,
}
#[derive(Serialize, Deserialize)]
struct StoredGroup {
    resource_type: String,
    managed: bool,
    limit_bytes: u64,
    recovery_percent: f64,
}
fn group_type(leaf: &str) -> &str {
    match leaf {
        "collection" => "Collections",
        "job" | "task" => "Jobs",
        "read" | "write" | "info" | "error" | "debug" | "trace" => "Logs",
        _ => "Custom",
    }
}
impl Quotas {
    fn revision(&self) -> Result<String> {
        if self.pool_bytes.is_none()
            && self.managed.is_none()
            && self.scopes.is_empty()
            && self.groups.is_empty()
        {
            return Ok("unset".into());
        }
        Ok(revision(&serde_json::to_vec(self)?))
    }
    fn validate(&self, scopes: &BTreeSet<Scope>, maximum: u64) -> std::result::Result<(), Failure> {
        if self.pool_bytes.is_some_and(|v| v > SAFE.min(maximum))
            || self.scopes.len() + self.groups.len() > 10000
        {
            return Err(bad("Quota exceeds available capacity"));
        }
        let mut groups = BTreeSet::new();
        let mut assigned: BTreeMap<&[String], u64> = BTreeMap::new();
        let mut limits = BTreeMap::from([(&[][..], self.pool_bytes.unwrap_or(maximum))]);
        let mut entries = BTreeSet::new();
        for group in &self.groups {
            if group.path.len() != 3
                || !scopes.contains(&group.path)
                || !(0.0..=100.0).contains(&group.recovery_percent)
                || group.limit_bytes > SAFE
                || !scopes.iter().any(|p| {
                    p.len() == 4
                        && p.starts_with(&group.path)
                        && group_type(&p[3]) == group.resource_type
                })
                || !groups.insert((&group.path, &group.resource_type))
            {
                return Err(bad("Invalid resource group quota"));
            }
        }
        for row in &self.scopes {
            if row.path.is_empty()
                || !scopes.contains(&row.path)
                || !entries.insert(&row.path)
                || row.limit_bytes.is_some_and(|n| n > SAFE)
            {
                return Err(bad("Invalid quota scope"));
            }
            if let Some(r) = &row.recovery {
                let valid = match r.unit.as_str() {
                    "percent" => (0.0..=100.0).contains(&r.value),
                    "bytes" => (0.0..=SAFE as f64).contains(&r.value) && r.value.fract() == 0.0,
                    _ => false,
                };
                if row.path.len() != 4 || !valid {
                    return Err(bad("Invalid leaf recovery"));
                }
            }
            if row.managed == Some(false) {
                continue;
            }
            if let Some(limit) = row.limit_bytes {
                if self.pool_bytes.is_none() {
                    return Err(bad("Select a trunk quota first"));
                }
                if row.path.len() == 4
                    && self.groups.iter().any(|g| {
                        g.managed
                            && row.path.starts_with(&g.path)
                            && group_type(&row.path[3]) == g.resource_type
                    })
                {
                    continue;
                }
                if row
                    .recovery
                    .as_ref()
                    .is_some_and(|r| r.unit == "bytes" && r.value > limit as f64)
                {
                    return Err(bad("Recovery exceeds quota"));
                }
                limits.insert(&row.path, limit);
            }
        }
        let mut reserve = |scope: &[String], limit: u64| -> std::result::Result<(), Failure> {
            let (parent, capacity) = (0..=scope.len())
                .rev()
                .find_map(|n| limits.get_key_value(&scope[..n]))
                .expect("root pool");
            let remaining = assigned.entry(*parent).or_insert(*capacity);
            *remaining = remaining
                .checked_sub(limit)
                .ok_or_else(|| bad("Child allotments exceed their source pool"))?;
            Ok(())
        };
        for (&path, &limit) in &limits {
            if !path.is_empty() {
                reserve(&path[..path.len() - 1], limit)?
            }
        }
        for group in &self.groups {
            if group.managed {
                if self.pool_bytes.is_none() {
                    return Err(bad("Select a trunk quota first"));
                }
                reserve(&group.path, group.limit_bytes)?
            }
        }
        Ok(())
    }
    fn sections(&self) -> BTreeMap<Scope, Section> {
        let mut out = BTreeMap::new();
        if self.managed.is_some() || self.pool_bytes.is_some() {
            out.insert(
                vec![],
                Section {
                    managed: self.managed,
                    limit_bytes: self.pool_bytes,
                    ..Default::default()
                },
            );
        }
        for row in &self.scopes {
            if row.managed.is_some() || row.limit_bytes.is_some() || row.recovery.is_some() {
                out.insert(
                    row.path.clone(),
                    Section {
                        managed: row.managed,
                        limit_bytes: row.limit_bytes,
                        recovery: row.recovery.clone(),
                        ..Default::default()
                    },
                );
            }
        }
        for g in &self.groups {
            out.entry(g.path.clone())
                .or_default()
                .groups
                .push(StoredGroup {
                    resource_type: g.resource_type.clone(),
                    managed: g.managed,
                    limit_bytes: g.limit_bytes,
                    recovery_percent: g.recovery_percent,
                });
        }
        out
    }
}
fn load(root: &Path, scopes: &BTreeSet<Scope>) -> Result<Quotas> {
    let mut result = Quotas::default();
    for path in scopes {
        let (_, doc) = policy::document(&policy::path(root, path)?)?;
        let Some(quota) = doc.get("quota") else {
            continue;
        };
        let q: Section = serde_json::from_value(quota.clone())?;
        if path.is_empty() {
            result.pool_bytes = q.limit_bytes;
            result.managed = q.managed
        } else if q.limit_bytes.is_some() || q.managed.is_some() || q.recovery.is_some() {
            result.scopes.push(Allocation {
                path: path.clone(),
                managed: q.managed,
                limit_bytes: q.limit_bytes,
                recovery: q.recovery,
            })
        }
        for g in q.groups {
            result.groups.push(Group {
                path: path.clone(),
                resource_type: g.resource_type,
                managed: g.managed,
                limit_bytes: g.limit_bytes,
                recovery_percent: g.recovery_percent,
            });
        }
    }
    Ok(result)
}
const JOURNAL: &str = ".quota-publication";
pub(super) fn recover(root: &Path) -> Result<()> {
    let journal = root.join(JOURNAL);
    if !journal.try_exists()? {
        return Ok(());
    }
    let updates: Vec<(Scope, String)> = serde_json::from_slice(&fs::read(&journal)?)?;
    for (scope, raw) in updates {
        policy::save(&policy::path(root, &scope)?, raw.as_bytes())?;
    }
    fs::remove_file(journal)?;
    crate::sync_directory(root)?;
    Ok(())
}
fn save(root: &Path, scopes: &BTreeSet<Scope>, next: Quotas) -> Result<()> {
    let mut desired = next.sections();
    let mut updates = Vec::new();
    for scope in scopes {
        let path = policy::path(root, scope)?;
        let (_, mut doc) = policy::document(&path)?;
        let value = desired
            .remove(scope)
            .map(serde_json::to_value)
            .transpose()?;
        if value.as_ref() == doc.get("quota") {
            continue;
        }
        let map = doc.as_object_mut().ok_or("Invalid configuration")?;
        if let Some(value) = value {
            map.insert("quota".into(), value);
        } else {
            map.remove("quota");
        }
        let raw = policy::encode(&doc)?;
        if raw.len() > 1 << 20 {
            return Err("Configuration exceeds 1 MiB".into());
        }
        updates.push((scope, raw));
    }
    if !updates.is_empty() {
        crate::ingress::atomic(&root.join(JOURNAL), &serde_json::to_vec(&updates)?)?;
        recover(root)?;
    }
    Ok(())
}
fn capacity(root: &Path) -> Result<(Value, u64)> {
    let stat = fs4::statvfs(root)?;
    let dev = crate::platform::identity_at(root, &root.metadata()?)?.0;
    let mut owned = 0;
    storage::files(root, &mut |path, meta| {
        if crate::platform::identity_at(path, meta)?.0 != dev {
            return Err("Quota root spans multiple filesystems".into());
        }
        owned += crate::platform::allocated(path, meta)?;
        Ok(())
    })?;
    let total = stat.total_space();
    let available = stat.available_space();
    let maximum = total.min(available.saturating_add(owned));
    Ok((
        json!({"totalBytes":total,"availableBytes":available,"ownedBytes":owned,"maximumBytes":maximum}),
        maximum,
    ))
}
pub(super) async fn quotas(
    State(api): State<Api>,
    RawQuery(query): RawQuery,
    method: Method,
    headers: HeaderMap,
    body: Body,
) -> std::result::Result<Response, Failure> {
    if query.is_some() {
        return Err(bad("Unexpected quota parameters"));
    }
    let next: Option<Quotas> = if method == Method::PUT {
        Some(serde_json::from_slice(&to_bytes(body, 2 << 20).await.map_err(bad)?).map_err(bad)?)
    } else {
        None
    };
    tokio::task::spawn_blocking(move || {
        let root = api.node.root();
        let _lock = lease(root, next.is_some()).map_err(unavailable)?;
        let scopes = storage::scopes(&api.node, &api.cache).map_err(unavailable)?;
        let (disk, maximum) = capacity(root).map_err(unavailable)?;
        let mut current = load(root, &scopes).map_err(unavailable)?;
        if let Some(next) = next {
            verify(&headers, &current.revision().map_err(unavailable)?)?;
            next.validate(&scopes, maximum)?;
            save(root, &scopes, next).map_err(unavailable)?;
            current = load(root, &scopes).map_err(unavailable)?;
        }
        let rev = current.revision().map_err(unavailable)?;
        Ok(response(
            json!({"enforced":false,"policy":current,"disk":disk,"revision":rev}),
            &rev,
        ))
    })
    .await
    .map_err(unavailable)?
}
