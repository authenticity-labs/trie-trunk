//! Lower a prepared SQL projection into the existing Seed row request.
use crate::Result;
use serde_json::{Value, json};

pub(crate) fn rows(plan: &Value, query: &mut Value) -> Result<Vec<(String, String)>> {
    if let Some(predicate) = plan.get("predicate") {
        query["where"] = data_seeds::request::language_predicate(predicate)?;
    }
    if let Some(order) = plan.get("orderBy") {
        query["orderBy"] = order.clone();
    }
    let selection = plan["relational"]["selection"]
        .as_array()
        .ok_or("Missing SQL selection")?;
    if !selection.is_empty() {
        let raw_fields: std::collections::HashSet<_> = selection
            .iter()
            .filter(|s| s["cast"].is_null())
            .filter_map(|s| s["field"].as_str())
            .collect();
        let mut reserved = raw_fields.clone();
        reserved.extend(selection.iter().filter_map(|s| s["alias"].as_str()));
        let mut aliases = Vec::with_capacity(selection.len());
        let mut casts = Vec::new();
        for (i, s) in selection.iter().enumerate() {
            let field = s["field"].as_str().ok_or("Missing SQL field")?;
            let alias = s["alias"].as_str().ok_or("Missing SQL alias")?;
            let key = if s["cast"].is_null() {
                field.to_owned()
            } else {
                // SQL output names may shadow input columns. Keep both values
                // separately addressable in the reader's name-keyed row.
                let mut key = alias.to_owned();
                if raw_fields.contains(alias) {
                    key = format!("$cast{i}");
                    while reserved.contains(key.as_str()) {
                        key.push('_');
                    }
                }
                casts.push(json!({"field":field,"alias":key,"cast":s["cast"]}));
                key
            };
            aliases.push((key, alias.to_owned()));
        }
        query["select"] = json!(aliases.iter().map(|(key, _)| key).collect::<Vec<_>>());
        if !casts.is_empty() {
            query["casts"] = json!(casts);
        }
        return Ok(aliases);
    }
    Ok(Vec::new())
}

/// PostgreSQL exposes each service as a schema and resource/type as a table.
pub(crate) fn table_name(resource: &str, kind: &str) -> String {
    format!("{resource}.{}", kind.replace('.', "-"))
}

pub(crate) fn relation_name(resource: &str, kind: &str, current: bool) -> String {
    let table = table_name(resource, kind);
    if current {
        format!("{table}.current")
    } else {
        table
    }
}

/// A named relation exposes the newest registered minor of each selected
/// storage family. Keep the complete branch list for decoding historical PACs.
pub(crate) fn projection_definitions(
    trie: &data_seeds::registration::Snapshot,
    branches: &[u16],
) -> Result<Vec<u32>> {
    let mut current = std::collections::BTreeMap::new();
    for &id in branches {
        let route = trie.route(id)?;
        let entry = current
            .entry((route.source()?, route.major))
            .or_insert((route.minor, route.definition));
        if route.minor > entry.0 {
            *entry = (route.minor, route.definition);
        }
    }
    Ok(current
        .into_values()
        .map(|(_, definition)| definition)
        .collect())
}

/// Resolve a SQL table only among the branches admitted by the CLI scope.
pub(crate) fn prepare(node: &crate::Node, branches: &[u16], text: &str) -> Result<Value> {
    use data_seeds::language::taxonomy::Source;
    let trie = node.trie();
    let resolve = |name: &[String]| {
        let mut target: Option<Source> = None;
        for &id in branches {
            let route = trie.route(id).map_err(|e| e.to_string())?;
            let table = relation_name(
                &route.resource,
                &route.resource_type,
                route.pods().map_err(|e| e.to_string())?.is_some(),
            );
            let matches = match name {
                [t] => t == &table,
                [s, t] => s == &route.service && t == &table,
                _ => false,
            };
            if !matches {
                continue;
            }
            let source = target.get_or_insert_with(|| Source {
                cache: route.cache.clone(),
                service: route.service.clone(),
                resource: route.resource.clone(),
                kind: route.resource_type.clone(),
                branches: Vec::new(),
            });
            if (
                &source.cache,
                &source.service,
                &source.resource,
                &source.kind,
            ) != (
                &route.cache,
                &route.service,
                &route.resource,
                &route.resource_type,
            ) {
                return Err(format!(
                    "Ambiguous SQL table {} in selected scope",
                    name.join(".")
                ));
            }
            source.branches.push(id);
        }
        target.ok_or_else(|| format!("Unknown SQL table {} in selected scope", name.join(".")))
    };
    let mut event_branches = Vec::new();
    for &id in branches {
        if trie.route(id)?.pods()?.is_none() {
            event_branches.push(id)
        }
    }
    let mut table_fields = Vec::new();
    let fields = |source: Option<&Source>| -> std::result::Result<_, String> {
        let definitions = match source {
            Some(table) => {
                projection_definitions(&trie, &table.branches).map_err(|e| e.to_string())?
            }
            None => event_branches
                .iter()
                .map(|&id| trie.route(id).map(|r| r.definition))
                .collect::<std::result::Result<_, _>>()
                .map_err(|e| e.to_string())?,
        };
        let mut known = std::collections::HashSet::new();
        let mut names = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for definition in definitions {
            if !seen.insert(definition) {
                continue;
            }
            let description = trie
                .registered()
                .describe(definition)
                .map_err(|e| e.to_string())?;
            for field in description["fields"]
                .as_array()
                .ok_or("Missing Definition fields")?
            {
                let name = field["name"].as_str().ok_or("Missing field name")?;
                if known.insert(name.to_owned()) {
                    names.push(name.to_owned());
                    if source.is_some() {
                        table_fields.push(name.to_owned());
                    }
                }
                for selector in field["selectors"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                {
                    if known.insert(selector.to_owned()) {
                        names.push(selector.to_owned());
                    }
                }
            }
        }
        Ok(names)
    };
    let mut prepared = data_seeds::language::prepare_scoped(text, &resolve, fields)?;
    if let Some(selection) = prepared["plan"]
        .get_mut("relational")
        .and_then(|r| r.get_mut("selection"))
        .and_then(Value::as_array_mut)
    {
        if selection.is_empty() {
            selection.extend(
                table_fields
                    .into_iter()
                    .map(|name| json!({"field":name,"alias":name})),
            );
        }
    }
    if let Some(id) = prepared["plan"]["table"]["branches"]
        .as_array()
        .and_then(|ids| ids.first())
        .and_then(Value::as_u64)
        && trie.route(u16::try_from(id)?)?.pods()?.is_some()
    {
        prepared["plan"]["source"] = json!("current");
    }
    if prepared["plan"]["table"].is_null() && prepared["plan"]["join"].is_null() {
        prepared["branches"] = json!(event_branches);
    }
    Ok(prepared)
}
