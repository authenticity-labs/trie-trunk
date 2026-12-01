//! Half-open ranges used by the browser's sparse replication requests.
use super::{Failure, bad};
use data_seeds::{TIME_HOUR_MS as HOUR, summaries::SUMMARY_DAY_MS as DAY};
use std::collections::BTreeMap;

pub(crate) const MAX_TIMELINE_HOURS: u64 = 8 * 366 * 24;

pub(super) type Parameters = BTreeMap<String, Vec<String>>;

pub(super) fn parameters(
    raw: &str,
    singular: &[&str],
    repeated: &[&str],
) -> Result<Parameters, Failure> {
    let mut out = Parameters::new();
    for (key, value) in form_urlencoded::parse(raw.as_bytes()) {
        if !singular.contains(&key.as_ref()) && !repeated.contains(&key.as_ref()) {
            return Err(bad("Unknown resource parameter"));
        }
        let values = out.entry(key.to_string()).or_default();
        if !values.is_empty() && singular.contains(&key.as_ref()) {
            return Err(bad(format!("Duplicate {key}")));
        }
        values.push(value.into_owned());
    }
    Ok(out)
}

pub(super) fn interval(raw: &str) -> Result<(u64, u64), Failure> {
    let (a, b) = raw
        .split_once(',')
        .ok_or_else(|| bad("Expected a half-open range"))?;
    let (a, b) = (
        a.parse::<u64>().map_err(bad)?,
        b.parse::<u64>().map_err(bad)?,
    );
    if a >= b {
        return Err(bad("Range must have a positive extent"));
    }
    Ok((a, b))
}

pub(super) fn windows(
    operation: &str,
    q: &Parameters,
    now: u64,
) -> Result<Vec<(u64, u64)>, Failure> {
    let mut ranges = Vec::new();
    let day = operation == "summaries";
    let time = operation == "timelines";
    for item in q.get("range").into_iter().flatten() {
        let (a, b) = interval(item)?;
        if a % HOUR != 0
            || (b - a) % (if day { DAY } else { HOUR }) != 0
            || b >= 1 << 48
            || time && ranges.last().is_some_and(|&(_, last)| a < last)
        {
            return Err(bad("Invalid replication range"));
        }
        ranges.push((a, b));
    }
    if let Some(from) = q.get("beginTime") {
        if day || time && !ranges.is_empty() {
            return Err(bad("Conflicting window selectors"));
        }
        let from = from[0].parse::<u64>().map_err(bad)?;
        let end = q
            .get("endTime")
            .map(|v| v[0].parse::<u64>())
            .transpose()
            .map_err(bad)?
            .unwrap_or(if time { (now / HOUR + 1) * HOUR } else { now });
        if end <= from || end >= 1 << 48 || time && (from % HOUR != 0 || end % HOUR != 0) {
            return Err(bad("Invalid time window"));
        }
        ranges.push((from, end));
    } else if q.contains_key("endTime") {
        return Err(bad("Missing beginTime"));
    }
    if ranges.is_empty() || ranges.len() > if day { 1024 } else { 128 } {
        return Err(bad("Invalid number of ranges"));
    }
    ranges.sort_unstable();
    let mut merged = Vec::<(u64, u64)>::new();
    for (a, b) in ranges {
        if let Some(last) = merged.last_mut().filter(|last| last.1 >= a) {
            last.1 = last.1.max(b);
        } else {
            merged.push((a, b));
        }
    }
    let count: u64 = merged.iter().map(|(a, b)| (b - a).div_ceil(HOUR)).sum();
    if count
        > if day {
            1024 * 24
        } else if time {
            MAX_TIMELINE_HOURS
        } else {
            65536
        }
    {
        return Err(bad("Replication window exceeds limit"));
    }
    Ok(merged)
}
