//! Client-local scans report only folded term fingerprints once per completed query.
use super::{Api, Failure, bad, work};
use axum::{Json, extract::State, http::StatusCode};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Report {
    branches: Vec<u16>,
    terms: Vec<String>,
}

pub(super) async fn record(
    State(api): State<Api>,
    Json(report): Json<Report>,
) -> Result<StatusCode, Failure> {
    if report.branches.is_empty()
        || report.branches.len() > 32
        || report.terms.is_empty()
        || report.terms.len() > 16
    {
        return Err(bad("Invalid search term batch"));
    }
    let mut terms = Vec::with_capacity(report.terms.len());
    for text in report.terms {
        if text.len() != 16 || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(bad("Invalid term fingerprint"));
        }
        terms.push(u64::from_str_radix(&text, 16).map_err(bad)?);
    }
    terms.sort_unstable();
    terms.dedup();
    work(move || {
        if api
            .node
            .owns_search_branches(&report.branches, Some(&api.cache))?
        {
            api.node.search_terms.record(terms);
        }
        Ok(())
    })
    .await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(super) async fn ranked(State(api): State<Api>) -> Json<Vec<Value>> {
    Json(
        api.node
            .search_terms
            .ranked()
            .into_iter()
            .map(|(key, count)| json!({"fingerprint": format!("{key:016x}"), "score": count}))
            .collect(),
    )
}
