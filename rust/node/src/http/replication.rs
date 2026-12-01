//! Stream registered publication extents from pinned file descriptors. The
//! node owns live bytes and the codec owns Pack, index, and timeline layouts.
use trunk_uuid_index::positional::FileExt;
use super::{
    Api, Failure, bad, hidden,
    streams::{Selector, selected},
    unavailable,
    windows::{interval, parameters, windows},
};
use crate::publication::{Snapshot, SnapshotKind};
use axum::{
    body::{Body, Bytes},
    extract::{Path, RawQuery, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use data_seeds::{TIME_HEADER_BYTES, summaries::SUMMARY_DAY_MS as DAY};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashSet, VecDeque},
    fs::File,
    io,
    ops::Range,
    sync::Arc,
};
use trie_trunk_taxonomy::registration::Route;

enum Piece {
    File(Range<u64>),
    Bytes(Bytes),
}
#[derive(Default)]
struct Output {
    file: Option<Arc<File>>,
    parts: VecDeque<Piece>,
    length: u64,
}

impl Output {
    fn extent(&mut self, r: Range<u64>) {
        self.length += r.end - r.start;
        if let Some(Piece::File(last)) = self
            .parts
            .back_mut()
            .filter(|p| matches!(p,Piece::File(last) if last.end==r.start))
        {
            last.end = r.end;
        } else {
            self.parts.push_back(Piece::File(r));
        }
    }
    fn bytes(&mut self, data: Bytes) {
        self.length += data.len() as u64;
        self.parts.push_back(Piece::Bytes(data));
    }
    fn response(self, lease: Snapshot, slot: tokio::sync::OwnedSemaphorePermit) -> Response {
        let (send, receive) = tokio::sync::mpsc::channel::<io::Result<Bytes>>(2);
        let length = self.length;
        tokio::task::spawn_blocking(move || {
            let (_lease, _slot) = (lease, slot);
            for part in self.parts {
                match part {
                    Piece::Bytes(bytes) => {
                        if send.blocking_send(Ok(bytes)).is_err() {
                            return;
                        }
                    }
                    Piece::File(r) => {
                        let Some(file) = &self.file else {
                            let _ =
                                send.blocking_send(Err(io::Error::other("Missing published file")));
                            return;
                        };
                        let mut at = r.start;
                        while at < r.end {
                            let mut bytes = vec![0; (r.end - at).min(32768) as usize];
                            if let Err(e) = file.read_exact_at(&mut bytes, at) {
                                let _ = send.blocking_send(Err(e));
                                return;
                            }
                            at += bytes.len() as u64;
                            if send.blocking_send(Ok(bytes.into())).is_err() {
                                return;
                            }
                        }
                    }
                }
            }
        });
        let chunks = futures::stream::unfold(receive, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });
        (
            [(header::CONTENT_LENGTH, length.to_string())],
            Body::from_stream(chunks),
        )
            .into_response()
    }
}

pub(super) async fn read(
    State(api): State<Api>,
    Path(parts): Path<[String; 5]>,
    RawQuery(raw): RawQuery,
    headers: HeaderMap,
) -> Result<Response, Failure> {
    let [cache, service, resource, kind, operation] = parts;
    let (single, repeat): (&[&str], &[&str]) = match operation.as_str() {
        "timelines" => (
            &["definition", "bounds", "beginTime", "endTime"],
            &["range"],
        ),
        "packs" => (
            &["definition", "beginTime", "endTime", "states"],
            &["range"],
        ),
        "summaries" => (&["definition", "format"], &["range"]),
        "strings" => (&["definition"], &["id"]),
        "indexes" => (&["definition", "generation"], &["rows"]),
        _ => return Err(hidden()),
    };
    let query = parameters(raw.as_deref().unwrap_or(""), single, repeat)?;
    let route = selected(
        &api,
        &[cache, service, resource, kind],
        &headers,
        &Selector {
            branch: None,
            definition: query.get("definition").map(|v| v[0].clone()),
        },
        false,
    )?;
    let branch = route.branch;
    if let Some(bounds) = query.get("bounds") {
        if bounds[0] != "1" || query.len() != 1 {
            return Err(bad("Invalid bounds selector"));
        }
        let extent = super::work(move || api.node.time_bounds(&[branch])).await?;
        let mut response = axum::Json(extent).into_response();
        response.headers_mut().insert("trunk-branch", branch.into());
        return Ok(response);
    }
    let slot = api
        .sessions
        .clone()
        .try_acquire_owned()
        .map_err(unavailable)?;
    tokio::task::spawn_blocking(move || prepare(&api, &route, &operation, &query, &headers, slot))
        .await
        .map_err(unavailable)?
}

fn prepare(
    api: &Api,
    route: &Route,
    operation: &str,
    q: &super::windows::Parameters,
    headers: &HeaderMap,
    slot: tokio::sync::OwnedSemaphorePermit,
) -> Result<Response, Failure> {
    let now = crate::ingress::now();
    if let Some(format) = q.get("format") {
        if format[0] != "box" || q.contains_key("range") {
            return Err(bad("Expected a complete summary BOX"));
        }
        let mut snapshot = api.node.publication(route.branch, &[], SnapshotKind::Summaries, None, now)
            .map_err(unavailable)?;
        let files = snapshot.published.as_mut().ok_or_else(|| unavailable("Missing publication"))?;
        let time = data_seeds::TimeTrie::open(Arc::new(std::mem::take(&mut files.time))).map_err(unavailable)?;
        let mut output = Output::default();
        output.file = Some(Arc::new(files.summaries.take().ok_or_else(|| unavailable("Missing required summary BOX"))?));
        // An append replaces the old footer. Stream immutable PAC bytes and the
        // footer captured under the same publication lock as the time header.
        let footer = std::mem::take(&mut files.summary_footer);
        let end = files.summary_length.checked_sub(footer.len() as u64).ok_or_else(|| unavailable("Invalid summary footer"))?;
        output.extent(0..end);
        output.bytes(footer.into());
        let mut response = output.response(snapshot, slot);
        let headers = response.headers_mut();
        headers.insert("trunk-branch", route.branch.into());
        headers.insert("definition-version", route.digest.parse().map_err(unavailable)?);
        headers.insert("trunk-generation", crate::presentation::hex(&time.header().generation).parse().map_err(unavailable)?);
        headers.insert("trunk-sealed-through", time.header().sealed.into());
        headers.insert("content-type", axum::http::HeaderValue::from_static("application/octet-stream"));
        return Ok(response);
    }
    let (kind, ranges) = match operation {
        "packs" => (SnapshotKind::Packs, windows(operation, q, now)?),
        "timelines" => (SnapshotKind::Timeline, windows(operation, q, now)?),
        "summaries" => (SnapshotKind::Summaries, windows(operation, q, now)?),
        _ => (SnapshotKind::Packs, Vec::new()),
    };
    let (mut snapshot, files) = api
        .snapshots
        .select(&api.node, route, &ranges, kind, now)
        .map_err(unavailable)?;
    let time = &files.time;
    let h = time.header();
    let generation = crate::presentation::hex(&h.generation);
    let origin = &files.origin;
    let mut metadata = HeaderMap::new();
    metadata.insert("trunk-branch", route.branch.into());
    fn set(h: &mut HeaderMap, key: &'static str, value: impl ToString) -> Result<(), Failure> {
        h.insert(key, value.to_string().parse().map_err(unavailable)?);
        Ok(())
    }
    set(&mut metadata, "trunk-generation", &generation)?;
    set(&mut metadata, "trunk-generation-sequence", 1)?;
    set(&mut metadata, "definition-version", &route.digest)?;
    set(&mut metadata, "trunk-source", route.source().map_err(bad)?)?;
    if let Some(container) = origin {
        let info =
            data_seeds::packs::Publication::from_container(container).map_err(unavailable)?;
        set(&mut metadata, "trunk-beds-length", info.length)?;
        set(&mut metadata, "trunk-beds-packs", info.count)?;
    }
    let mut output = Output::default();
    let storage = route.event_storage().map_err(bad)?;
    let prefix = format!("{}/{}", storage.directory, storage.stem);
    let (format, mime) = match operation {
        "strings" => {
            if headers
                .get("trunk-generation")
                .is_none_or(|v| v != generation.as_str())
            {
                return Err((
                    StatusCode::PRECONDITION_FAILED,
                    "BOX generation changed".into(),
                ));
            }
            let ids = q
                .get("id")
                .filter(|ids| !ids.is_empty() && ids.len() <= crate::origin::STRING_BATCH)
                .ok_or_else(|| bad("Expected 1–256 string ordinals"))?;
            let mut seen = HashSet::new();
            let mut entries = Vec::with_capacity(ids.len());
            for id in ids {
                let id = id.parse::<u32>().map_err(bad)?;
                if !seen.insert(id) {
                    return Err(bad("Duplicate string ordinal"));
                }
                let value = origin
                    .as_ref()
                    .and_then(|b| b.string(id as usize))
                    .ok_or_else(hidden)?;
                entries.push((id, value));
            }
            return Ok((metadata, axum::Json(entries)).into_response());
        }
        "timelines" => {
            set(&mut metadata, "trunk-path", format!("{prefix}.time"))?;
            if !snapshot.open_counts.is_empty() {
                metadata.insert(
                    "trunk-open-counts",
                    axum::http::HeaderValue::from_bytes(&snapshot.open_counts)
                        .map_err(unavailable)?,
                );
            }
            output.bytes(Bytes::copy_from_slice(&time.bytes()[..TIME_HEADER_BYTES]));
            for (a, b) in ranges {
                for span in time.spans(a, b).map_err(bad)? {
                    output.bytes(Bytes::copy_from_slice(&time.bytes()[span]));
                }
            }
            ("time-trie/0", "application/octet-stream")
        }
        "indexes" => {
            if q.get("generation").is_none_or(|v| v[0] != generation) {
                return Err((StatusCode::CONFLICT, "Index generation changed".into()));
            }
            let rows = q
                .get("rows")
                .filter(|s| !s.is_empty() && s.len() <= 128)
                .ok_or_else(|| bad("Expected 1–128 row ranges"))?;
            let segments = files.segments().map_err(unavailable)?;
            let mut last = 0;
            for row in rows {
                let (a, b) = interval(row)?;
                if a < last
                    || segments.binary_search_by_key(&a, |s| s.0).is_err()
                    || segments.binary_search_by_key(&b, |s| s.1).is_err()
                {
                    return Err(bad("Rows must select complete ordered segments"));
                }
                let width = data_seeds::HourIndex::ROW_BYTES as u64;
                let end = b
                    .checked_mul(width)
                    .filter(|&n| n <= files.index_length)
                    .ok_or_else(|| bad("Index range exceeds publication"))?;
                output.extent(a * width..end);
                last = b;
            }
            output.file = Some(
                files
                    .index
                    .clone()
                    .ok_or_else(|| unavailable("Missing index file"))?,
            );
            ("index-segments/0", "application/octet-stream")
        }
        "summaries" => {
            let tag = format!("\"{:x}\"", Sha256::digest(snapshot.registry.bytes()));
            if headers
                .get("trunk-registry")
                .is_some_and(|v| v != tag.as_str())
            {
                return Err((
                    StatusCode::PRECONDITION_FAILED,
                    "Summary registry changed".into(),
                ));
            }
            set(&mut metadata, "trunk-registry", tag)?;
            set(&mut metadata, "trunk-path", format!("{prefix}.summ"))?;
            let mut active = std::mem::take(&mut snapshot.summaries)
                .into_iter()
                .collect::<std::collections::HashMap<_, _>>();
            let index = &files.summary;
            let calendar = time.summary_calendar().map_err(unavailable)?;
            let first = calendar.day(h.first).map_err(unavailable)?.start;
            let mut count = 0;
            for (a, b) in ranges {
                if calendar.day(a).map_err(bad)?.start != a
                    || calendar.day(b).map_err(bad)?.start != b
                {
                    return Err(bad("Expected complete calendar days"));
                }
                for day in (a..b).step_by(DAY as usize) {
                    if let Some(bytes) = active.remove(&day) {
                        output.bytes(bytes.into());
                    } else {
                        let ord = day
                            .checked_sub(first)
                            .ok_or_else(|| bad("Day predates retained storage"))?
                            / DAY;
                        output.extent(
                            index
                                .as_ref()
                                .ok_or_else(|| {
                                    (
                                        StatusCode::CONFLICT,
                                        "Summary storage is not published".into(),
                                    )
                                })?
                                .storage_range(ord as usize)
                                .map_err(unavailable)?,
                        );
                    }
                    count += 1;
                }
            }
            output.file = files.summaries.clone();
            set(&mut metadata, "trunk-pack-count", count)?;
            ("summary-packs/0", "application/pil")
        }
        "packs" => {
            for (a, b) in ranges {
                for leaf in time.range(a, b).map_err(bad)? {
                    let leaf = leaf.map_err(unavailable)?;
                    if leaf.count == 0 {
                        continue;
                    }
                    let start = api.node.configuration().storage.address(&leaf);
                    let end = origin
                        .as_ref()
                        .ok_or_else(|| unavailable("Missing Pack footer"))?
                        .next_address();
                    let available = end
                        .checked_sub(start)
                        .ok_or_else(|| unavailable("Pack outside publication"))?;
                    let mut prefix = [0; data_seeds::pack::MAX_PREFIX];
                    let n = available.min(prefix.len() as u64) as usize;
                    files
                        .packs
                        .as_ref()
                        .ok_or_else(|| unavailable("Missing Pack file"))?
                        .read_exact_at(&mut prefix[..n], start)
                        .map_err(unavailable)?;
                    let size =
                        data_seeds::pack::stored_length(&prefix[..n]).map_err(unavailable)?;
                    if size > available {
                        return Err(unavailable("Truncated Pack"));
                    }
                    output.extent(start..start + size);
                }
            }
            for bytes in std::mem::take(&mut snapshot.live) {
                output.bytes(bytes.into());
            }
            output.file = files.packs.clone();
            for (key, ms) in [
                ("trunk-sealed-through", h.sealed),
                ("trunk-retained-from", h.first),
            ] {
                let date = chrono::DateTime::from_timestamp_millis(ms as i64)
                    .ok_or_else(|| unavailable("Invalid timeline date"))?;
                set(
                    &mut metadata,
                    key,
                    date.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true),
                )?;
            }
            set(&mut metadata, "trunk-window-to", now)?;
            ("seed-packs/0", "application/pil")
        }
        _ => return Err(hidden()),
    };
    set(&mut metadata, "content-type", mime)?;
    set(&mut metadata, "trunk-format", format)?;
    Ok((metadata, output.response(snapshot, slot)).into_response())
}
