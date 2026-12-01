//! Authenticated origin reads pinned to the local Beds publication.
mod bootstrap;
use crate::Result;
use axum::http::{HeaderMap, HeaderValue, Uri};
use data_seeds::{TextMatch, TextPosting, reader::PostingWindow};
use serde::{Deserialize, Serialize};
use std::{
    net::IpAddr,
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};
use trie_trunk_taxonomy::registration::Route;

pub(crate) const MAX_BYTES: usize = 1 << 20;
pub(crate) const STRING_BATCH: usize = 256;
pub(crate) const MAX_HOURS: usize = 4096;

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Operation {
    Equal,
    Contains,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Lookup {
    pub generation: String,
    pub hours: Vec<u64>,
    pub from: u64,
    pub to: u64,
    pub fields: Vec<String>,
    pub op: Operation,
    pub value: String,
}

pub(crate) fn endpoint(value: &str) -> Result<Uri> {
    let uri: Uri = value.parse()?;
    let host = uri.host().ok_or("Missing replication origin host")?;
    let loopback = host.eq_ignore_ascii_case("localhost")
        || host
            .trim_matches(['[', ']'])
            .parse::<IpAddr>()
            .is_ok_and(|ip| ip.is_loopback());
    if !(uri.scheme_str() == Some("https") || uri.scheme_str() == Some("http") && loopback)
        || value.contains(['@', '#', '?', '\\'])
        || !matches!(uri.path(), "" | "/")
    {
        return Err("Expected an HTTPS replication origin or loopback HTTP address".into());
    }
    Ok(uri)
}

#[derive(Clone, Default)]
pub(crate) struct Client {
    agent: Arc<OnceLock<ureq::Agent>>,
    bearer: Option<(Uri, HeaderValue)>,
}

impl Client {
    pub(crate) fn authorize(&mut self, url: &str, token: &str) -> Result<()> {
        if token.is_empty() {
            return Err("Missing origin token".into());
        }
        let mut header = HeaderValue::try_from(format!("Bearer {token}"))?;
        header.set_sensitive(true);
        self.bearer = Some((endpoint(url)?, header));
        Ok(())
    }

    fn agent(&self) -> &ureq::Agent {
        self.agent.get_or_init(|| {
            ureq::Agent::config_builder()
                .proxy(None)
                .max_redirects(0)
                .timeout_global(Some(Duration::from_secs(3)))
                .build()
                .into()
        })
    }

    fn bearer(&self, origin: &Uri) -> Option<&HeaderValue> {
        self.bearer
            .as_ref()
            .filter(|(bound, _)| {
                bound.scheme() == origin.scheme() && bound.authority() == origin.authority()
            })
            .map(|(_, bearer)| bearer)
    }

    pub(crate) fn pack(
        &self,
        url: &str,
        route: &Route,
        time: &data_seeds::TimeHeader,
        hour: u64,
        replica: &data_seeds::replication::Replica,
        maximum: usize,
        budget: &data_seeds::MemoryBudget,
    ) -> Result<(
        data_seeds::replication::ReceivedPack,
        data_seeds::MemoryLease,
    )> {
        let origin = endpoint(url)?;
        let source = route.source()?;
        let end = hour
            .checked_add(data_seeds::TIME_HOUR_MS)
            .ok_or("Hour overflow")?;
        let url = format!(
            "{}?range={hour},{end}",
            resource_url(&origin, &source, "packs")
        );
        let mut request = self
            .agent()
            .get(url)
            .config()
            .timeout_global(Some(Duration::from_secs(30)))
            .build()
            .header("Trunk-Branch", route.branch.to_string())
            .header("Definition-Version", &route.digest);
        if let Some(bearer) = self.bearer(&origin) {
            request = request.header("Authorization", bearer);
        }
        let mut response = request.call()?;
        let headers = response.headers();
        let date = |name| {
            single(headers, name)
                .and_then(|v| chrono::DateTime::parse_from_rfc3339(v).ok())
                .and_then(|t| u64::try_from(t.timestamp_millis()).ok())
        };
        if response.status().as_u16() != 200
            || !matches_route(headers, route, &crate::presentation::hex(&time.generation))
            || single(headers, "trunk-source") != Some(source.as_str())
            || single(headers, "content-type") != Some("application/pil")
            || single(headers, "trunk-format") != Some("seed-packs/0")
            || single(headers, "trunk-beds-length").and_then(|v| v.parse().ok())
                != Some(replica.length())
            || single(headers, "trunk-beds-packs").and_then(|v| v.parse().ok())
                != Some(replica.count())
            || date("trunk-retained-from") != Some(time.first)
            // Sealing empty hours extends coverage without changing the pinned BOX.
            || date("trunk-sealed-through").is_none_or(|sealed| {
                sealed < time.sealed || sealed % data_seeds::TIME_HOUR_MS != 0
            })
        {
            return Err("Origin PAC differs from pinned publication".into());
        }
        let size = single(headers, "content-length")
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|&n| n > 0 && n <= maximum)
            .ok_or("Invalid origin PAC extent")?;
        let lease = budget.reserve(size)?;
        let mut bytes = vec![0; size];
        std::io::Read::read_exact(&mut response.body_mut().as_reader(), &mut bytes)?;
        Ok((
            data_seeds::replication::ReceivedPack::bounded(Arc::new(bytes), 0..size, maximum)?,
            lease,
        ))
    }

    pub(crate) fn strings(
        &self,
        url: &str,
        route: &Route,
        generation: &str,
        ids: &[usize],
        budget: &data_seeds::MemoryBudget,
    ) -> Result<Vec<(usize, String)>> {
        if ids.is_empty() || ids.len() > STRING_BATCH {
            return Err("Invalid BOX dictionary request size".into());
        }
        let origin = endpoint(url)?;
        let source = route.source()?;
        let query = ids
            .iter()
            .map(|id| format!("id={id}"))
            .collect::<Vec<_>>()
            .join("&");
        let url = format!("{}?{query}", resource_url(&origin, &source, "strings"));
        let mut request = self
            .agent()
            .get(url)
            .header("Trunk-Generation", generation)
            .header("Trunk-Branch", route.branch.to_string())
            .header("Definition-Version", &route.digest);
        if let Some(bearer) = self.bearer(&origin) {
            request = request.header("Authorization", bearer);
        }
        let mut response = request.call()?;
        let headers = response.headers();
        if response.status().as_u16() != 200
            || !matches_route(headers, route, generation)
            || single(headers, "trunk-source") != Some(source.as_str())
            || single(headers, "content-type") != Some("application/json")
        {
            return Err("Origin BOX strings differ from pinned publication".into());
        }
        let size = single(headers, "content-length")
            .and_then(|s| s.parse::<usize>().ok())
            .ok_or("Invalid BOX dictionary response length")?;
        let _lease = budget.reserve(size)?;
        let entries: Vec<(usize, String)> = serde_json::from_reader(
            response
                .body_mut()
                .with_config()
                .limit((size as u64).saturating_add(1))
                .reader(),
        )?;
        if !entries.iter().map(|e| e.0).eq(ids.iter().copied()) {
            return Err("Origin BOX strings differ from requested ordinals".into());
        }
        Ok(entries)
    }

    pub(crate) fn addresses(
        &self,
        url: &str,
        route: &Route,
        window: &PostingWindow<'_>,
        term: TextPosting<'_>,
    ) -> Result<Option<Vec<u8>>> {
        let origin = endpoint(url)?;
        let endpoint = resource_url(&origin, &route.source()?, "pointers");
        let time = window.time.header();
        let generation = crate::presentation::hex(&time.generation);
        let range = window.range();
        let mut lookup = Lookup {
            generation: generation.clone(),
            hours: Vec::new(),
            from: range.start,
            to: range.end,
            fields: term.fields.iter().map(|f| (*f).to_owned()).collect(),
            value: term.value.into(),
            op: match term.operation {
                TextMatch::Equal => Operation::Equal,
                TextMatch::Contains => Operation::Contains,
            },
        };
        let deadline = Instant::now() + Duration::from_secs(3);
        let mut bytes = Vec::new();
        for hours in window.hours.chunks(MAX_HOURS) {
            let Some(timeout) = deadline.checked_duration_since(Instant::now()) else {
                return Ok(None);
            };
            lookup.hours.clear();
            lookup.hours.extend_from_slice(hours);
            let mut request = self
                .agent()
                .post(&endpoint)
                .config()
                .timeout_global(Some(timeout))
                .build()
                .header("Content-Type", "application/json")
                .header("Trunk-Branch", route.branch.to_string())
                .header("Definition-Version", &route.digest);
            if let Some(bearer) = self.bearer(&origin) {
                request = request.header("Authorization", bearer);
            }
            let mut response = request.send(serde_json::to_vec(&lookup)?.as_slice())?;
            if response.status().as_u16() != 200
                || !matches_publication(response.headers(), route, time, &generation)
            {
                return Ok(None);
            }
            let remaining = MAX_BYTES - bytes.len();
            // The origin sends the exact extent, including zero for a verified miss.
            let Some(size) = single(response.headers(), "content-length")
                .and_then(|v| v.parse::<usize>().ok())
                .filter(|n| *n <= remaining && n % 8 == 0)
            else {
                return Ok(None);
            };
            let received = std::io::copy(
                &mut response
                    .body_mut()
                    .with_config()
                    .limit(size as u64 + 1)
                    .reader(),
                &mut bytes,
            )?;
            if received != size as u64 {
                return Ok(None);
            }
        }
        Ok(Some(bytes))
    }
}

fn resource_url(origin: &Uri, source: &str, operation: &str) -> String {
    let parts = source
        .split('/')
        .map(|part| {
            form_urlencoded::byte_serialize(part.as_bytes())
                .collect::<String>()
                .replace('+', "%20")
        })
        .collect::<Vec<_>>();
    format!(
        "{}://{}/{}/{operation}",
        origin.scheme().unwrap(),
        origin.authority().unwrap(),
        parts.join("/")
    )
}

fn single<'a>(headers: &'a HeaderMap, key: &str) -> Option<&'a str> {
    let mut values = headers.get_all(key).iter();
    let value = values.next()?.to_str().ok()?;
    values.next().is_none().then_some(value)
}

fn matches_publication(
    headers: &HeaderMap,
    route: &Route,
    time: &data_seeds::TimeHeader,
    generation: &str,
) -> bool {
    single(headers, "content-type") == Some("application/octet-stream")
        && matches_route(headers, route, generation)
        && single(headers, "trunk-retained-from").and_then(|v| v.parse::<u64>().ok())
            == Some(time.first)
        && single(headers, "trunk-sealed-through").and_then(|v| v.parse::<u64>().ok())
            == Some(time.sealed)
}

fn matches_route(headers: &HeaderMap, route: &Route, generation: &str) -> bool {
    single(headers, "trunk-branch").and_then(|v| v.parse::<u16>().ok()) == Some(route.branch)
        && single(headers, "definition-version") == Some(route.digest.as_str())
        && single(headers, "trunk-generation") == Some(generation)
}
