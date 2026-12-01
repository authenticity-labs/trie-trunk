//! HTTP adapters over the registered node. The taxonomy selects the data and
//! the same Rust owner handles durable writes, indexed reads, and publication.
mod pointers;
mod search_terms;
mod network;
pub use network::Listeners;
mod configuration;
mod quota;
mod registry;
mod replication;
mod snapshot;
mod storage;
mod streams;
mod windows;
pub(crate) use windows::MAX_TIMELINE_HOURS;
use crate::{Node, Result};
use axum::{
    Json, Router,
    extract::{Path, Query, Request, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{net::SocketAddr, sync::Arc};
use subtle::ConstantTimeEq;

#[derive(Clone)]
struct Loopback;

#[derive(Clone)]
struct Api {
    node: Arc<Node>,
    snapshots: Arc<snapshot::Cache>,
    cache: String,
    token: Option<HeaderValue>,
    registrations: Arc<tokio::sync::Semaphore>,
    sessions: Arc<tokio::sync::Semaphore>,
}
type Failure = (StatusCode, String);
fn bad(msg: impl ToString) -> Failure {
    (StatusCode::BAD_REQUEST, msg.to_string())
}
fn unavailable(e: impl ToString) -> Failure {
    (StatusCode::SERVICE_UNAVAILABLE, e.to_string())
}
fn hidden() -> Failure {
    (StatusCode::NOT_FOUND, "Unknown resource".into())
}

fn api(node: Arc<Node>, cache: String, token: Option<String>, limits: &crate::policy::concurrency::Concurrency) -> Result<Router> {
    let token = token
        .filter(|s| !s.is_empty())
        .map(|s| HeaderValue::try_from(format!("Bearer {s}")))
        .transpose()?;
    let state = Api {
        snapshots: Default::default(),
        node,
        cache,
        token,
        registrations: Arc::new(tokio::sync::Semaphore::new(limits.registrations)),
        sessions: Arc::new(tokio::sync::Semaphore::new(limits.stream_sessions)),
    };
    Ok(Router::new()
        .route("/caches", get(caches))
        .route(
            "/rejections",
            get(|q: axum::extract::RawQuery| async move {
                match q.0.as_deref() {
                    Some("format=availability") => Json(json!({"available":false})).into_response(),
                    _ => (
                        StatusCode::PRECONDITION_FAILED,
                        "No registered rejection source",
                    )
                        .into_response(),
                }
            }),
        )
        .route(
            "/diagnostics/searches",
            get(|| async {
                (
                    StatusCode::PRECONDITION_FAILED,
                    "No registered diagnostics source",
                )
            }),
        )
        .route("/search-terms", get(search_terms::ranked).post(search_terms::record)
            .layer(axum::extract::DefaultBodyLimit::max(2048)))
        .route("/storage", get(storage::storage))
        .route("/storage/quotas", get(quota::quotas).put(quota::quotas))
        .route(
            "/configurations",
            get(configuration::configure).put(configuration::configure),
        )
        .route(
            "/{cache}/{service}/{resource}/{kind}/{read}",
            get(replication::read),
        )
        .route("/{cache}/registries", get(registry::registries))
        .route(
            "/{cache}/definitions",
            get(registry::definition)
                .post(registry::register)
                .put(registry::register),
        )
        .route(
            "/definitions",
            post(registry::register_default).put(registry::register_default),
        )
        .route(
            "/{cache}/{service}/{resource}/leaves",
            get(registry::leaves).patch(registry::leaves),
        )
        .route("/{cache}/{service}/{resource}/collections", get(collection))
        .route("/{cache}/{service}/{resource}/{kind}/pods", get(pods))
        .route("/{cache}/{service}/{resource}/{kind}/pointers", post(pointers::lookup))
        .route(
            "/{cache}/{service}/{resource}/{kind}/seeds",
            post(streams::seed).get(streams::producer),
        )
        .route(
            "/{cache}/{service}/{resource}/{kind}/roots",
            get(streams::subscriber),
        )
        .layer(middleware::from_fn_with_state(state.clone(), guard))
        .with_state(state))
}

async fn guard(State(api): State<Api>, request: Request, next: Next) -> Response {
    if let Some(token) = &api.token {
        let mut headers = request.headers().get_all(header::AUTHORIZATION).iter();
        if !headers
            .next()
            .is_some_and(|v| bool::from(v.as_bytes().ct_eq(token.as_bytes())))
            || headers.next().is_some()
        {
            return StatusCode::UNAUTHORIZED.into_response();
        }
    }
    if api.token.is_none() && request.extensions().get::<Loopback>().is_some() {
        let local = request
            .headers()
            .get(header::HOST)
            .and_then(|h| h.to_str().ok())
            .and_then(|h| h.parse::<axum::http::uri::Authority>().ok())
            .is_some_and(|a| {
                a.host().eq_ignore_ascii_case("localhost")
                    || a.host()
                        .trim_matches(['[', ']'])
                        .parse::<std::net::IpAddr>()
                        .is_ok_and(|ip| ip.is_loopback())
            });
        if !local {
            return StatusCode::FORBIDDEN.into_response();
        }
    }
    if request.uri().path().contains('%') {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let mut r = next.run(request).await;
    r.headers_mut()
        .entry(header::CACHE_CONTROL)
        .or_insert(HeaderValue::from_static("no-store"));
    r.headers_mut().insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    r
}

async fn caches(
    State(api): State<Api>,
    headers: HeaderMap,
) -> std::result::Result<Response, Failure> {
    let pil = headers
        .get(header::ACCEPT)
        .is_some_and(|h| h == "application/pil");
    let (bytes, mime) = work(move || {
        let catalog = api.node.trie().catalog(&api.cache)?;
        let value = json!({"caches":catalog.sources,"collections":catalog.collections});
        Ok(if pil {
            (
                pil_codec::object::encode_value(&pil_codec::json_view::native_json(&value)?)?,
                "application/pil",
            )
        } else {
            (serde_json::to_vec(&value)?, "application/json")
        })
    })
    .await?;
    Ok(metadata(&headers, mime, bytes))
}

fn metadata(headers: &HeaderMap, mime: &'static str, bytes: Vec<u8>) -> Response {
    let tag = format!("\"{:x}\"", Sha256::digest(&bytes));
    let matches = |key| {
        headers
            .get(key)
            .is_some_and(|v| v == "*" || v == tag.as_str())
    };
    let status = if headers.contains_key(header::IF_MATCH) && !matches(header::IF_MATCH) {
        StatusCode::PRECONDITION_FAILED
    } else if matches(header::IF_NONE_MATCH) {
        StatusCode::NOT_MODIFIED
    } else {
        StatusCode::OK
    };
    let mut response = if status == StatusCode::OK {
        bytes.into_response()
    } else {
        status.into_response()
    };
    let out = response.headers_mut();
    out.insert(
        header::ETAG,
        HeaderValue::from_str(&tag).expect("hex digest"),
    );
    out.insert(header::CONTENT_TYPE, HeaderValue::from_static(mime));
    out.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, no-cache"),
    );
    out.insert(
        header::VARY,
        HeaderValue::from_static("Authorization, Accept"),
    );
    response
}

async fn work<T: Send + 'static>(
    job: impl FnOnce() -> Result<T> + Send + 'static,
) -> std::result::Result<T, Failure> {
    tokio::task::spawn_blocking(job)
        .await
        .map_err(unavailable)?
        .map_err(|e| {
            if e.is::<crate::InputError>()
                || e.downcast_ref::<std::io::Error>()
                    .is_some_and(|e| e.kind() == std::io::ErrorKind::InvalidInput)
            {
                bad(e)
            } else {
                unavailable(e)
            }
        })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Search {
    q: String,
}
async fn pods(
    State(api): State<Api>,
    Path(parts): Path<[String; 4]>,
    Query(search): Query<Search>,
) -> std::result::Result<Response, Failure> {
    if parts[0] != api.cache {
        return Err(hidden());
    }
    let source = parts.join("/");
    Ok(Json(work(move || api.node.find_objects(&source, &search.q)).await?).into_response())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct History {
    #[serde(rename = "type")]
    typ: String,
    kind: Option<String>,
    id: Option<String>,
    token: Option<String>,
    begin_time: Option<u64>,
    end_time: Option<u64>,
}
async fn collection(
    State(api): State<Api>,
    Path(parts): Path<[String; 3]>,
    Query(q): Query<History>,
) -> std::result::Result<Response, Failure> {
    if parts[0] != api.cache {
        return Err(hidden());
    }
    if q.typ.is_empty() || q.typ.contains('/') {
        return Err(bad("Select an object type"));
    }
    let source = format!("{}/{}", parts.join("/"), q.typ);
    let node = api.node;
    let result = match q.kind.as_deref() {
        Some("stats")
            if q.id.is_none()
                && q.token.is_none()
                && q.begin_time.is_none()
                && q.end_time.is_none() =>
        {
            work(move || node.browse(&source, None, true)).await?
        }
        None | Some("state") => {
            let state = q.kind.is_some();
            if state && (q.begin_time.is_some() || q.end_time.is_some())
                || !state && q.token.is_some()
            {
                return Err(bad("Invalid history parameters"));
            }
            let id = q.id.ok_or_else(|| bad("Missing object ID"))?;
            uuid::Uuid::parse_str(&id).map_err(bad)?;
            let from = q.begin_time.unwrap_or(0);
            let to = q.end_time.unwrap_or(1 << 48);
            if from >= to || to > 1 << 48 {
                return Err(bad("Invalid history window"));
            }
            let result = work(move || node.history(&source, &id, from, to, state)).await?;
            if state {
                let token = result["token"]
                    .as_str()
                    .ok_or_else(|| unavailable("Missing state token"))?;
                json!({"token":token,"current":Some(token)==q.token.as_deref()})
            } else {
                result
            }
        }
        _ => return Err(bad("Invalid collection parameters")),
    };
    Ok(Json(result).into_response())
}

pub struct Origin {
    _runtime: tokio::runtime::Runtime,
    pub addresses: Vec<SocketAddr>,
    _socket: Option<network::SocketFile>,
}
impl Origin {
    pub fn start(
        node: Arc<Node>,
        addr: SocketAddr,
        cache: String,
        token: Option<String>,
    ) -> Result<Self> {
        Self::listen(
            node,
            cache,
            token,
            Listeners {
                http: Some(addr),
                unix: None,
                https: vec![],
                quic: vec![],
                cert: None,
                key: None,
                ca: None,
            },
        )
    }
}
