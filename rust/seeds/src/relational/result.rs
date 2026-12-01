//! Final SQL operations on reduced rows, before a transport applies pagination.
use super::*;
use std::cmp::Ordering;

fn missing(v: &Json) -> bool {
    v.is_null() || v.get("$absent") == Some(&Json::Bool(true))
}

pub(super) fn distinct_key(v: &Json) -> String {
    match v {
        Json::String(s) => serde_json::to_string(&pil_codec::text::fold(s).as_ref()).unwrap(),
        _ => v.to_string(),
    }
}

fn compare(a: &Json, b: &Json, desc: bool, nulls_first: bool) -> Ordering {
    let nulls = missing(a).cmp(&missing(b));
    if nulls != Ordering::Equal {
        return if nulls_first { nulls.reverse() } else { nulls };
    }
    if missing(a) {
        return Ordering::Equal;
    }
    let order = if let (Ok(a), Ok(b)) = (Num::read(a), Num::read(b)) {
        a.cmp(b)
    } else if let (Some(a), Some(b)) = (a.as_str(), b.as_str()) {
        pil_codec::text::compare(a, b)
    } else {
        a.to_string().cmp(&b.to_string())
    };
    if desc { order.reverse() } else { order }
}

pub(super) fn finish(
    spec: &Json,
    mut columns: Vec<String>,
    mut rows: Vec<Vec<Json>>,
    mut memory: Retained,
) -> Result<Json, String> {
    if let Some(output) = spec.get("result") {
        let visible = output["visible"]
            .as_u64()
            .and_then(|n| usize::try_from(n).ok())
            .filter(|&n| n <= columns.len())
            .ok_or("Invalid visible columns")?;
        if let Some(having) = output.get("having") {
            let mut filtered = Vec::new();
            for row in rows {
                let values: serde_json::Map<_, _> =
                    columns.iter().cloned().zip(row.iter().cloned()).collect();
                if matches_row(&json!({"values":values}), having)? {
                    filtered.push(row);
                }
            }
            rows = filtered;
        }
        if output["distinct"] == true {
            let mut seen = std::collections::HashSet::new();
            let mut unique = Vec::new();
            for row in rows {
                let key: Vec<_> = row[..visible].iter().map(distinct_key).collect();
                if !seen.contains(&key) {
                    memory.charge(96 + key.iter().map(|s| 32 + s.len()).sum::<usize>())?;
                    seen.insert(key);
                    unique.push(row);
                }
            }
            rows = unique;
        }
        let mut order = Vec::new();
        for k in output["order"].as_array().into_iter().flatten() {
            let i = k["column"]
                .as_u64()
                .and_then(|n| usize::try_from(n).ok())
                .filter(|&i| i < columns.len())
                .ok_or("Invalid result sort column")?;
            order.push((i, k["desc"] == true, k["nullsFirst"] == true));
        }
        if !order.is_empty() {
            rows.sort_by(|a, b| {
                order
                    .iter()
                    .map(|&(i, d, n)| compare(&a[i], &b[i], d, n))
                    .find(|v| !v.is_eq())
                    .unwrap_or(Ordering::Equal)
            });
        }
        columns.truncate(visible);
        for row in &mut rows {
            row.truncate(visible);
        }
    }
    Ok(json!({"columns":columns,"rows":rows}))
}
