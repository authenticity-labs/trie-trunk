//! Optimistic updates to registered filesystem scopes.
use super::{
    Api, Failure, bad,
    storage::{Scope, scopes},
    unavailable,
};
use crate::{Result, policy};
use axum::{
    Json,
    body::{Body, to_bytes},
    extract::{Query, State},
    http::{HeaderMap, Method, StatusCode, header},
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::fs::File;
use std::path::Path;
pub(super) fn lease(root: &Path, write: bool) -> Result<File> {
    let lock = crate::ingress::file(&root.join(".configurations.lock"))?;
    if write {
        lock.lock()?
    } else {
        lock.lock_shared()?
    }
    if root.join(".quota-publication").try_exists()? {
        if !write {
            lock.unlock()?;
            lock.lock()?;
        }
        super::quota::recover(root)?;
    }
    Ok(lock)
}
pub(super) fn revision(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
pub(super) fn verify(headers: &HeaderMap, rev: &str) -> std::result::Result<(), Failure> {
    if headers
        .get(header::IF_MATCH)
        .is_some_and(|v| v == format!("\"{rev}\"").as_str())
    {
        Ok(())
    } else {
        Err((
            StatusCode::PRECONDITION_FAILED,
            "Settings changed. Reload before saving.".into(),
        ))
    }
}
pub(super) fn response(value: Value, rev: &str) -> Response {
    ([(header::ETAG, format!("\"{rev}\""))], Json(value)).into_response()
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Selector {
    scope: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Update {
    category: String,
    values: Map<String, Value>,
}

fn category(key: &str) -> Option<&'static str> {
    if policy::concurrency::maximum(key).is_some() { return Some("concurrency"); }
    Some(match key {
        "pac.algorithm" | "summary.algorithm" | "pac.level" | "summary.level" => "compression",
        "staging.max_bytes" | "staging.max_records" | "staging.max_disk_bytes" => "staging",
        "search_index" | "object_index" | "cache_invalidation" | "text_search_strategy" => "indexing",
        "summary_utc_offset_hours"
        | "replication.origin"
        | "replication.index_period"
        | "replication.data"
        | "replication.provisional_tail" => "replication",
        _ => return None,
    })
}
fn valid(key: &str, v: &Value) -> bool {
    if v.is_null() {
        return true;
    }
    if let Some(max) = policy::concurrency::maximum(key) {
        return v.as_u64().is_some_and(|n| (1..=max).contains(&n));
    }
    match key {
        "pac.algorithm" | "summary.algorithm" => {
            matches!(v.as_str(), Some("zstd" | "gzip" | "brotli"))
        }
        "pac.level" | "summary.level" => v.as_u64().is_some_and(|n| n <= 22),
        "search_index" | "object_index" | "cache_invalidation" => v.is_boolean(),
        "text_search_strategy" => matches!(v.as_str(),Some("automatic"|"direct"|"deep")),
        "replication.origin" => v.as_str().is_some_and(|s| crate::origin::endpoint(s).is_ok()),
        "replication.index_period" => {
            matches!(v.as_str(), Some("1h" | "4h" | "6h" | "12h" | "24h" | "day"))
        }
        "replication.data" => v == "lazy",
        "replication.provisional_tail" => v
            .as_str()
            .and_then(crate::policy::duration)
            .is_some_and(|d| d.as_secs() >= 900),
        "summary_utc_offset_hours" => v.as_i64().is_some_and(|n| (-12..=14).contains(&n)),
        _ => v.as_u64().is_some_and(|n| n < (1 << 53)),
    }
}
fn update(policy: &mut Value, change: Update, depth: usize) -> std::result::Result<(), Failure> {
    if !matches!(
        change.category.as_str(),
        "compression" | "indexing" | "replication" | "staging" | "concurrency"
    ) {
        return Err(bad("Unknown configuration category"));
    }
    if change.category == "concurrency" && depth != 0 {
        return Err(bad("Concurrency settings belong at the Trunk root"));
    }
    if policy.is_null() {
        *policy = json!({})
    }
    let map = policy
        .as_object_mut()
        .ok_or_else(|| bad("Invalid policy"))?;
    for (key, v) in change.values {
        if category(&key) != Some(&change.category)
            || !valid(&key, &v)
            || depth == 4 && (key.starts_with("staging.") || key == "object_index")
        {
            return Err(bad(format!("Invalid setting {key}")));
        }
        let (target, field) = if let Some((parent, field)) = key.split_once('.') {
            (
                map.entry(parent)
                    .or_insert_with(|| json!({}))
                    .as_object_mut()
                    .ok_or_else(|| bad("Invalid policy table"))?,
                field,
            )
        } else {
            (&mut *map, key.as_str())
        };
        if v.is_null() {
            target.remove(field);
        } else {
            target.insert(field.into(), v);
        }
    }
    map.retain(|_, v| !v.as_object().is_some_and(Map::is_empty));
    Ok(())
}
pub(super) async fn configure(
    State(api): State<Api>,
    Query(q): Query<Selector>,
    method: Method,
    headers: HeaderMap,
    body: Body,
) -> std::result::Result<Response, Failure> {
    let scope: Scope = serde_json::from_str(&q.scope).map_err(bad)?;
    let change: Option<Update> = if method == Method::PUT {
        Some(serde_json::from_slice(&to_bytes(body, 1 << 20).await.map_err(bad)?).map_err(bad)?)
    } else {
        None
    };
    tokio::task::spawn_blocking(move||{
        let scopes=scopes(&api.node,&api.cache).map_err(unavailable)?;
        if !scopes.contains(&scope){return Err(bad("Unknown configuration scope"))}
        let root=api.node.root();
        let _lock=lease(root,change.is_some()).map_err(unavailable)?;
        let path=policy::path(root,&scope).map_err(unavailable)?;
        let (mut raw,mut doc)=policy::document(&path).map_err(unavailable)?;
        if let Some(change)=change{
            verify(&headers,&revision(&raw))?;
            update(&mut doc["policy"],change,scope.len())?;
            let effective=api.node.effective_policy_with(&scope,Some(&doc)).map_err(bad)?;
            for section in ["pac","summary"]{
                let algorithm=effective.get(&format!("{section}.algorithm")).and_then(Value::as_str).unwrap_or("zstd");
                let level=effective.get(&format!("{section}.level")).and_then(Value::as_u64).unwrap_or(1);
                if !(match algorithm{"gzip"=>0..=9,"brotli"=>0..=11,_=>1..=22}).contains(&level){return Err(bad("Level outside codec range"))}
            }
            raw=policy::encode(&doc).map_err(bad)?.into_bytes();
            policy::save(&path,&raw).map_err(unavailable)?;
        }
        let rev=revision(&raw);
        let effective=api.node.effective_policy(&scope).map_err(unavailable)?;
        Ok(response(json!({"scopes":scopes,"scope":scope,"file":path.file_name().and_then(|n|n.to_str()),"revision":rev,"exists":!raw.is_empty(),"inherit":doc["inherit"].as_bool().unwrap_or(true),"local":policy::flat(&doc["policy"]),"effective":effective,"transforms":[],
            "concurrencyLimits":if scope.is_empty(){policy::concurrency::limits()}else{Map::new()}}),&rev))
    }).await.map_err(unavailable)?
}
