//! Bootstrap and RX registration from one pinned registry snapshot.
use super::{Api, Failure, bad, hidden, metadata, unavailable, work};
use crate::{
    Node, RegistrationTarget, Result,
    read::{bounded, within},
};
use axum::{
    body::{Body, to_bytes},
    extract::{Path, Query, RawQuery, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use sha2::{Digest, Sha256};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RegistryQuery {
    kind: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct DefinitionQuery {
    file: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct LeafQuery {
    history: Option<u8>,
    revision: Option<usize>,
    parent: Option<u16>,
    after: Option<u16>,
    labels: Option<u8>,
    leaf: Option<u16>,
    definition: Option<String>,
}

fn inventory(node: &Node, cache: &str) -> Result<Vec<u8>> {
    let trie = node.trie();
    let mut catalog = trie.catalog(cache)?;
    let mut observed = Vec::with_capacity(catalog.files.len());
    for entry in &catalog.files {
        let mut file = entry.clone();
        if matches!(file.kind.as_str(), "packs" | "beds")
            && node
                .configuration()
                .storage
                .suffix()
                .trim_start_matches('.')
                != file.kind
        {
            continue;
        }
        if file.kind == "taxonomy" {
            file.digest = Some(format!("{:x}", Sha256::digest(trie.bytes())));
        } else {
            let path = match within(node.root(), &file.path) {
                Err(err)
                    if (file.kind == "state" || !file.bootstrap)
                        && err
                            .downcast_ref::<std::io::Error>()
                            .is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound) =>
                {
                    continue;
                }
                other => other?,
            };
            if file.bootstrap {
                let bytes = bounded(&path, 16 << 20)?;
                if file.kind == "state" {
                    let branch = file.branch_id.ok_or("Missing state branch")?;
                    file.definitions = trie
                        .branches()
                        .select([branch])
                        .leaves()?
                        .definitions(&bytes)?
                        .iter()
                        .map(|d| crate::presentation::hex(d))
                        .collect();
                }
                file.size = bytes.len() as u64;
                file.digest = Some(format!("{:x}", Sha256::digest(&bytes)));
            } else {
                let meta = path.metadata()?;
                if !meta.is_file() {
                    return Err("Expected a registered file".into());
                }
                file.size = meta.len();
            }
        }
        observed.push(file);
    }
    catalog.files_present(&observed)?;
    Ok(pil_codec::object::encode_value(
        &pil_codec::json_view::native_json(&serde_json::to_value(&catalog)?)?,
    )?)
}

pub(super) async fn registries(
    State(api): State<Api>,
    Path(cache): Path<String>,
    Query(q): Query<RegistryQuery>,
    headers: HeaderMap,
) -> std::result::Result<Response, Failure> {
    if cache != api.cache {
        return Err(hidden());
    }
    let (mime, bytes) = match q.kind.as_str() {
        "taxonomy" => ("application/octet-stream", api.node.trie().bytes().to_vec()),
        "inventory" => (
            "application/pil",
            work(move || inventory(&api.node, &cache)).await?,
        ),
        _ => return Err(bad("Unknown registry selector")),
    };
    Ok(metadata(&headers, mime, bytes))
}

pub(super) async fn definition(
    State(api): State<Api>,
    Path(cache): Path<String>,
    Query(q): Query<DefinitionQuery>,
    headers: HeaderMap,
) -> std::result::Result<Response, Failure> {
    if cache != api.cache {
        return Err(hidden());
    }
    let trie = api.node.trie();
    let artifact = trie.definition_file(&q.file).map_err(|_| hidden())?.clone();
    let bytes = work(move || {
        bounded(
            &within(api.node.root(), &format!("definitions/{}", q.file))?,
            16 << 20,
        )
    })
    .await?;
    if !artifact.matches(&bytes) {
        return Err((
            StatusCode::CONFLICT,
            "Definition changed during publication".into(),
        ));
    }
    Ok(metadata(&headers, "application/pil", bytes))
}

fn single<'a>(headers: &'a HeaderMap, key: &str) -> std::result::Result<Option<&'a str>, Failure> {
    let mut items = headers.get_all(key).iter();
    let value = items.next().map(|v| v.to_str().map_err(bad)).transpose()?;
    if items.next().is_some() {
        return Err(bad(format!("Duplicate {key}")));
    }
    Ok(value)
}

pub(super) async fn leaves(
    State(api): State<Api>,
    Path(parts): Path<[String; 3]>,
    Query(q): Query<LeafQuery>,
    method: axum::http::Method,
    headers: HeaderMap,
    body: Body,
) -> std::result::Result<Response, Failure> {
    if parts[0] != api.cache {
        return Err(hidden());
    }
    let trie = api.node.trie();
    let source = parts.join("/");
    let branch = single(&headers, "trunk-branch")?
        .map(str::parse::<u16>)
        .transpose()
        .map_err(bad)?;
    let path = if let Some(id) = branch {
        let route = trie.route(id).map_err(bad)?;
        if route.storage().map_err(bad)?.directory != source
            || q.definition.as_ref().is_some_and(|d| d != &route.digest)
        {
            return Err(bad("Branch does not match state resource"));
        }
        route.leaf_path().map_err(bad)?
    } else {
        trie.state_path(&source, q.definition.as_deref())
            .map_err(bad)?
    };
    if q.history.is_some() || q.revision.is_some() || q.parent.is_some() || q.after.is_some() {
        if method != axum::http::Method::GET
            || q.labels.is_some()
            || q.leaf.is_some()
            || q.definition.is_some()
        {
            return Err(bad("Invalid state history request"));
        }
        let history =
            q.history == Some(1) && q.revision.is_none() && q.parent.is_none() && q.after.is_none();
        if !history && (q.history.is_some() || q.revision.is_none() || q.parent.is_none()) {
            return Err(bad("Select history or a revision and parent"));
        }
        let id = branch.ok_or_else(|| bad("Select a registered leaf root"))?;
        return tokio::task::spawn_blocking(move || {
            let leaves = trie.branches().select([id]).leaves().map_err(bad)?;
            let read = within(api.node.root(), &path).and_then(|p| bounded(&p, 16 << 20));
            let raw = match read {
                Ok(bytes) => bytes,
                Err(e)
                    if history
                        && e.downcast_ref::<std::io::Error>()
                            .is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound) =>
                {
                    return Ok(axum::Json(Vec::<u8>::new()).into_response());
                }
                Err(e) => return Err(unavailable(e)),
            };
            if history {
                Ok(axum::Json(leaves.history(&raw).map_err(bad)?).into_response())
            } else {
                Ok(axum::Json(
                    leaves
                        .children(
                            &raw,
                            q.revision.unwrap(),
                            q.parent.unwrap(),
                            q.after.unwrap_or(0),
                        )
                        .map_err(bad)?,
                )
                .into_response())
            }
        })
        .await
        .map_err(unavailable)?;
    }
    if q.labels.is_some() || q.leaf.is_some() || method == axum::http::Method::PATCH {
        let id = branch.ok_or_else(|| bad("Select a registered leaf root"))?;
        let edit = method == axum::http::Method::PATCH;
        if q.definition.is_some()
            || if edit {
                q.leaf.is_none() || q.labels.is_some()
            } else {
                q.labels != Some(1) || q.leaf.is_some()
            }
        {
            return Err(bad("Invalid label selector"));
        }
        let label = if edit {
            if !headers.contains_key(header::IF_MATCH) {
                return Err((
                    StatusCode::PRECONDITION_REQUIRED,
                    "Read labels before editing".into(),
                ));
            }
            let bytes = to_bytes(body, 1024)
                .await
                .map_err(|_| (StatusCode::PAYLOAD_TOO_LARGE, "Label exceeds limit".into()))?;
            String::from_utf8(bytes.to_vec()).map_err(bad)?
        } else {
            String::new()
        };
        return tokio::task::spawn_blocking(move || {
            let path = within(api.node.root(), &path).map_err(|_| hidden())?;
            let directory =
                std::fs::File::open(path.parent().ok_or_else(hidden)?).map_err(unavailable)?;
            if edit {
                directory.lock().map_err(unavailable)?;
            }
            let raw = bounded(&path, 16 << 20).map_err(unavailable)?;
            let tag = |bytes: &[u8]| format!("\"{:x}-{id}\"", Sha256::digest(bytes));
            let mut rev = tag(&raw);
            let leaves = trie.branches().select([id]).leaves().map_err(bad)?;
            let mut reply = if let Some(leaf) = q.leaf {
                if headers[header::IF_MATCH] != rev.as_str() {
                    return Err((
                        StatusCode::PRECONDITION_FAILED,
                        "Leaf labels changed".into(),
                    ));
                }
                let next = leaves
                    .label(&raw, leaf, (!label.is_empty()).then_some(label.as_str()))
                    .map_err(bad)?;
                crate::ingress::atomic(&path, &next).map_err(unavailable)?;
                rev = tag(&next);
                StatusCode::NO_CONTENT.into_response()
            } else if headers
                .get(header::IF_NONE_MATCH)
                .is_some_and(|v| v == rev.as_str())
            {
                StatusCode::NOT_MODIFIED.into_response()
            } else {
                axum::Json(leaves.labels(&raw).map_err(bad)?).into_response()
            };
            let h = reply.headers_mut();
            h.insert(header::ETAG, rev.parse().map_err(unavailable)?);
            h.insert(
                header::VARY,
                axum::http::HeaderValue::from_static("Trunk-Branch, Authorization, Accept"),
            );
            h.insert("trunk-branch", id.into());
            Ok(reply)
        })
        .await
        .map_err(unavailable)?;
    }
    let bytes = work(move || bounded(&within(api.node.root(), &path)?, 16 << 20)).await?;
    let mut response = metadata(&headers, "application/octet-stream", bytes);
    if let Some(id) = branch {
        response.headers_mut().insert("trunk-branch", id.into());
    }
    Ok(response)
}

pub(super) async fn register_default(
    state: State<Api>,
    query: RawQuery,
    headers: HeaderMap,
    body: Body,
) -> std::result::Result<Response, Failure> {
    let cache = state.cache.clone();
    register(state, Path(cache), query, headers, body).await
}
pub(super) async fn register(
    State(api): State<Api>,
    Path(cache): Path<String>,
    RawQuery(query): RawQuery,
    headers: HeaderMap,
    body: Body,
) -> std::result::Result<Response, Failure> {
    if cache != api.cache {
        return Err(hidden());
    }
    if query.is_some() {
        return Err(bad("Registration placement belongs in headers"));
    }
    let mut target = RegistrationTarget {
        cache: cache.clone(),
        ..Default::default()
    };
    for (key, field) in [
        ("resource-service", &mut target.service),
        ("resource-name", &mut target.resource),
        ("resource-type", &mut target.resource_type),
        ("resource-split", &mut target.split),
    ] {
        if let Some(value) = single(&headers, key)? {
            *field = value.into();
        }
    }
    target.branch = single(&headers, "trunk-branch")?
        .map(str::parse)
        .transpose()
        .map_err(bad)?;
    if let Some(action) = single(&headers, "draft-action")? {
        use crate::registration::Action;
        target.action = Some(match action {
            "read" => Action::Read,
            "inspect" => Action::Inspect,
            "save" => Action::Save,
            "sample" => Action::Sample,
            "promote" => Action::Promote,
            _ => return Err(bad("Unknown Definition action")),
        });
    }
    let expected = if matches!(target.action, Some(crate::registration::Action::Sample)) {
        "application/json"
    } else { "application/pil" };
    if !single(&headers, "content-type")?.is_some_and(|s| s.split(';').next()
        .is_some_and(|m| m.trim().eq_ignore_ascii_case(expected)))
        || single(&headers, "content-encoding")?.is_some_and(|s| s != "identity")
    {
        return Err((StatusCode::UNSUPPORTED_MEDIA_TYPE, format!("Expected {expected}")));
    }
    target.fresh = single(&headers, "definition-fresh")?.map(str::parse).transpose().map_err(bad)?.unwrap_or(false);
    target.generation = single(&headers, "draft-generation")?.map(str::to_owned);
    target.discard = single(&headers, "draft-discard")?
        .map(str::parse)
        .transpose()
        .map_err(bad)?
        .unwrap_or(false);
    let permit = api
        .registrations
        .clone()
        .try_acquire_owned()
        .map_err(unavailable)?;
    let bytes = tokio::time::timeout(
        std::time::Duration::from_secs(300),
        to_bytes(body, 16 << 20),
    )
    .await
    .map_err(|_| (StatusCode::REQUEST_TIMEOUT, "Registration timed out".into()))?
    .map_err(|_| {
        (
            StatusCode::PAYLOAD_TOO_LARGE,
            "RX exceeds registration limit".into(),
        )
    })?;
    let registered = work(move || {
        let _permit = permit;
        api.node.registration(&target, &bytes)
    })
    .await?;
    let mut response = if let Some(bytes) = registered.bytes {
        ([(header::CONTENT_TYPE, "application/pil")], bytes).into_response()
    } else if let Some(model) = registered.model {
        axum::Json(model).into_response()
    } else {
        StatusCode::NO_CONTENT.into_response()
    };
    if let Some(generation) = registered.generation {
        response
            .headers_mut()
            .insert("draft-generation", generation.parse().map_err(unavailable)?);
    } else {
        response
            .headers_mut()
            .insert("trunk-branch", registered.branch.into());
        response.headers_mut().insert(
            header::LOCATION,
            format!("/{cache}/definitions?file={}", registered.file)
                .parse()
                .map_err(unavailable)?,
        );
    }
    Ok(response)
}
