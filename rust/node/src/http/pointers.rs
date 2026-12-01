//! Origin-only postings over sealed events. The replica retains the full predicate.
use super::{
    Api, Failure, bad,
    streams::{Selector, selected},
    unavailable,
};
use crate::origin::{Lookup, MAX_HOURS, Operation};
use crate::{
    ingress::suffix,
    read::{bounded, within},
};
use axum::{
    Json,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use data_seeds::{TIME_HOUR_MS as HOUR, TimeTrie};
use std::{fs::File, sync::Arc};

pub(super) async fn lookup(
    State(api): State<Api>,
    Path(parts): Path<[String; 4]>,
    headers: HeaderMap,
    Json(mut q): Json<Lookup>,
) -> std::result::Result<Response, Failure> {
    let route = selected(
        &api,
        &parts,
        &headers,
        &Selector {
            branch: None,
            definition: None,
        },
        false,
    )?;
    if q.from >= q.to
        || q.hours.is_empty()
        || q.hours.len() > MAX_HOURS
        || q.hours
            .iter()
            .any(|h| h % HOUR != 0 || *h >= q.to || h.saturating_add(HOUR) <= q.from)
        || !q.hours.windows(2).all(|w| w[0] < w[1])
        || q.fields.is_empty()
        || q.fields.len() > 32
        || q.fields.iter().any(|f| f.is_empty() || f.len() > 256)
        || q.value.is_empty()
        || q.value.len() > 4096
    {
        return Err(bad("Invalid event pointer selection"));
    }
    if matches!(q.op, Operation::Equal) && q.fields.len() != 1 {
        return Err(bad("Equality requires one field"));
    }
    q.fields.sort();
    q.fields.dedup();
    let slot = api
        .sessions
        .clone()
        .try_acquire_owned()
        .map_err(unavailable)?;
    tokio::task::spawn_blocking(move || {
        let _slot = slot;
        let local_read = || {
            let mut reply = StatusCode::NO_CONTENT.into_response();
            reply
                .headers_mut()
                .insert("trunk-branch", route.branch.into());
            reply
        };
        let policy = api.node.effective_policy(&parts).map_err(unavailable)?;
        if policy.contains_key("replication.origin")
            || policy.get("search_index").and_then(|v| v.as_bool()) == Some(false)
        {
            return Ok(local_read());
        }
        let paths = route.event_storage().map_err(unavailable)?;
        let prefix = within(api.node.root(), &paths.directory)
            .map_err(unavailable)?
            .join(paths.stem);
        let (time, file) = {
            let _guard = api
                .node
                .runtime
                .lock()
                .map_err(|_| unavailable("Trunk writer poisoned"))?;
            let time = TimeTrie::open(Arc::new(
                bounded(&suffix(&prefix, ".time"), 16 << 20).map_err(unavailable)?,
            ))
            .map_err(unavailable)?;
            let file = File::open(suffix(&prefix, ".indx")).map_err(unavailable)?;
            (time, file)
        };
        let h = time.header();
        let generation = crate::presentation::hex(&h.generation);
        if q.generation != generation
            || q.hours[0] < h.first
            || *q.hours.last().unwrap() >= h.sealed
        {
            return Err((StatusCode::CONFLICT, "Sealed time window changed".into()));
        }
        let index_length = file.metadata().map_err(unavailable)?.len();
        let storage = Arc::new(data_seeds::writer::NativeFiles(
            std::collections::HashMap::from([(1, file)]),
        ));
        let Some(bytes) = crate::event_postings::addresses(
            &api.node,
            &prefix,
            &time,
            &q.hours,
            &q.fields,
            &q.value,
            matches!(q.op, Operation::Equal),
            |_, leaf| {
                Ok(data_seeds::reader::published_row_range(
                    storage.clone(),
                    api.node.memory.clone(),
                    1,
                    index_length,
                    leaf,
                    &(q.from..q.to),
                )?)
            },
        )
        .map_err(unavailable)?
        else {
            return Ok(local_read());
        };
        let mut response = (
            [(axum::http::header::CONTENT_TYPE, "application/octet-stream")],
            bytes,
        )
            .into_response();
        let headers = response.headers_mut();
        headers.insert("trunk-branch", route.branch.into());
        headers.insert("trunk-generation", generation.parse().map_err(unavailable)?);
        headers.insert(
            "definition-version",
            route.digest.parse().map_err(unavailable)?,
        );
        headers.insert("trunk-retained-from", h.first.into());
        headers.insert("trunk-sealed-through", h.sealed.into());
        Ok(response)
    })
    .await
    .map_err(unavailable)?
}
