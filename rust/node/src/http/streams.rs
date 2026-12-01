use super::{Api, Failure, bad, hidden, unavailable, work};
use axum::{
    body::{Body, Bytes, to_bytes},
    extract::{
        Path, Query, State, WebSocketUpgrade,
        ws::{CloseFrame, Message, WebSocket},
    },
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use std::{sync::Arc, time::Duration};
#[cfg(unix)]
use tokio::io::AsyncReadExt;
#[cfg(windows)]
use futures::AsyncReadExt;
use trie_trunk_taxonomy::registration::Route;

use data_seeds::roots::{DURABLE_ACK, MAX_BATCH_BYTES, MAX_PIL_BYTES, SEEDS_PROTOCOL};
const LIVE: &str = "trunk.roots.v1";
type Reply = std::result::Result<Response, Failure>;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Selector {
    pub(super) branch: Option<u16>,
    pub(super) definition: Option<String>,
}

pub(super) fn selected(
    api: &Api,
    parts: &[String; 4],
    headers: &HeaderMap,
    q: &Selector,
    subscribe: bool,
) -> std::result::Result<Route, Failure> {
    if parts[0] != api.cache {
        return Err(hidden());
    }
    let mut ids = headers.get_all("trunk-branch").iter();
    let header = ids
        .next()
        .map(|s| {
            s.to_str()
                .ok()
                .and_then(|v| v.parse::<u16>().ok())
                .ok_or_else(|| bad("Invalid Trunk-Branch"))
        })
        .transpose()?;
    if ids.next().is_some()
        || (q.branch.is_some() && (!subscribe || header.is_some() && header != q.branch))
    {
        return Err(bad("Conflicting branch selection"));
    }
    let branch = header
        .or(q.branch)
        .filter(|b| *b != 0)
        .ok_or_else(|| bad("Select one registered branch"))?;
    let route = api.node.trie().route(branch).map_err(bad)?;
    if route.source().map_err(bad)? != parts.join("/") {
        return Err(bad("Trunk-Branch does not match resource"));
    }
    let mut versions = headers.get_all("definition-version").iter();
    if versions.next().is_some_and(|s| s != route.digest.as_str())
        || versions.next().is_some()
        || q.definition.as_ref().is_some_and(|s| s != &route.digest)
    {
        return Err(bad("Trunk-Branch Definition mismatch"));
    }
    Ok(route)
}

pub(super) async fn seed(
    State(api): State<Api>,
    Path(parts): Path<[String; 4]>,
    Query(q): Query<Selector>,
    headers: HeaderMap,
    body: Body,
) -> Reply {
    let route = selected(&api, &parts, &headers, &q, false)?;
    if !headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|s| {
            s.split(';')
                .next()
                .is_some_and(|m| m.trim().eq_ignore_ascii_case("application/pil"))
        })
        || headers
            .get(header::CONTENT_ENCODING)
            .is_some_and(|v| v != "identity")
    {
        return Err((
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "Full uncompressed application/pil required".into(),
        ));
    }
    let permit = api
        .sessions
        .clone()
        .try_acquire_owned()
        .map_err(unavailable)?;
    let bytes = to_bytes(body, MAX_PIL_BYTES).await.map_err(|_| {
        (
            StatusCode::PAYLOAD_TOO_LARGE,
            "Pill exceeds ingress limit".into(),
        )
    })?;
    let branch = route.branch;
    work(move || {
        let _permit = permit;
        api.node.ingest(branch, &bytes, crate::ingress::now())
    })
    .await?;
    Ok((
        StatusCode::NO_CONTENT,
        [
            ("trunk-branch", branch.to_string()),
            ("trunk-accepted", "1".to_owned()),
        ],
    )
        .into_response())
}

fn upgrade(
    ws: WebSocketUpgrade,
    headers: &HeaderMap,
    protocol: &'static str,
) -> std::result::Result<WebSocketUpgrade, Failure> {
    if let Some(origin) = headers.get(header::ORIGIN) {
        let origin = origin
            .to_str()
            .ok()
            .and_then(|v| v.parse::<axum::http::Uri>().ok());
        if !origin
            .as_ref()
            .and_then(|v| v.authority())
            .zip(headers.get(header::HOST))
            .is_some_and(|(a, h)| h == a.as_str())
        {
            return Err((StatusCode::FORBIDDEN, "Invalid WebSocket origin".into()));
        }
    }
    if !headers
        .get_all(header::SEC_WEBSOCKET_PROTOCOL)
        .iter()
        .filter_map(|h| h.to_str().ok())
        .flat_map(|v| v.split(','))
        .any(|v| v.trim() == protocol)
    {
        return Err(bad(format!("Expected {protocol}")));
    }
    Ok(ws
        .protocols([protocol])
        .max_message_size(MAX_BATCH_BYTES)
        .max_frame_size(MAX_BATCH_BYTES))
}
fn handshake(route: &Route, response: Response) -> Response {
    (
        [
            ("definition-version", route.digest.clone()),
            (
                "definition-revision",
                format!("{}.{}", route.major, route.minor),
            ),
        ],
        response,
    )
        .into_response()
}
async fn send(ws: &mut WebSocket, msg: Message) -> bool {
    matches!(
        tokio::time::timeout(Duration::from_secs(10), ws.send(msg)).await,
        Ok(Ok(()))
    )
}
async fn close(ws: &mut WebSocket, code: u16, reason: &'static str) {
    send(
        ws,
        Message::Close(Some(CloseFrame {
            code,
            reason: reason.into(),
        })),
    )
    .await;
}
pub(super) async fn producer(
    State(api): State<Api>,
    Path(parts): Path<[String; 4]>,
    Query(q): Query<Selector>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Reply {
    let route = selected(&api, &parts, &headers, &q, false)?;
    let ws = upgrade(ws, &headers, SEEDS_PROTOCOL)?;
    let permit = api
        .sessions
        .clone()
        .try_acquire_owned()
        .map_err(unavailable)?;
    let branch = route.branch;
    let response = ws.on_upgrade(move |mut ws| async move {
        let _permit = permit;
        while let Some(Ok(message)) = ws.recv().await {
            let wire = match message {
                Message::Binary(wire) => wire,
                Message::Ping(_) | Message::Pong(_) => continue,
                Message::Close(_) => break,
                _ => {
                    close(&mut ws, 1003, "Binary PIL batch required").await;
                    break;
                }
            };
            let node = api.node.clone();
            match work(move || node.ingest_batch(branch, &wire, crate::ingress::now())).await {
                Ok(_) => {
                    if !send(&mut ws, Message::Binary(Bytes::from_static(DURABLE_ACK))).await {
                        break;
                    }
                }
                Err((StatusCode::BAD_REQUEST, _)) => {
                    close(&mut ws, 1007, "Invalid registered PIL batch").await;
                    break;
                }
                Err(_) => {
                    close(&mut ws, 1011, "Ingress batch was not acknowledged").await;
                    break;
                }
            }
        }
    });
    Ok(handshake(&route, response))
}

struct LiveMessage(Arc<crate::roots::Message>);
impl AsRef<[u8]> for LiveMessage {
    fn as_ref(&self) -> &[u8] {
        &self.0.bytes
    }
}

pub(super) async fn subscriber(
    State(api): State<Api>,
    Path(parts): Path<[String; 4]>,
    Query(q): Query<Selector>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Reply {
    let route = selected(&api, &parts, &headers, &q, true)?;
    let ws = upgrade(ws, &headers, LIVE)?;
    let permit = api
        .sessions
        .clone()
        .try_acquire_owned()
        .map_err(unavailable)?;
    let sub = api
        .node
        .subscribe(route.branch, &route.digest, &parts.join("/"))
        .map_err(unavailable)?;
    let fd = sub.readiness().map_err(unavailable)?;
    fd.set_nonblocking(true).map_err(unavailable)?;
    #[cfg(windows)]
    let mut ready = async_io::Async::new(fd).map_err(unavailable)?;
    #[cfg(unix)]
    let mut ready = tokio::net::UnixStream::from_std(fd).map_err(unavailable)?;
    let response=ws.on_upgrade(move|mut ws|async move{
        let _permit=permit;
        let mut wake=[0;8];
        loop {
            tokio::select!{
                incoming=ws.recv()=> match incoming {
                    Some(Ok(Message::Ping(_)|Message::Pong(_)))=>continue, _=>break
                },
                result=ready.read(&mut wake)=> {
                    let Ok(n)=result else {break};
                    if n==0{close(&mut ws,1001,"Refresh branch and reconnect").await;break;}
                    for _ in 0..n {
                        let Ok(message)=sub.next() else {return};
                        if !send(&mut ws,Message::Binary(Bytes::from_owner(LiveMessage(message)))).await{return;}
                    }
                }
            }
        }
    });
    Ok(handshake(&route, response))
}
