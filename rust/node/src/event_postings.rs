//! Origin-only text postings. Seal from admitted PILs before the publication
//! checkpoint. Lookup opens only Tantivy and the published time/address indexes.
use crate::origin;
use crate::{Node, Result, ingress::suffix, read::bounded, sync_directory};
use data_seeds::{
    TIME_HOUR_MS, TimeTrie,
    registration::ingress::{OwnedIngress, publication::Publication},
};
use pil_codec::{Value, api::NativeValue};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fs,
    path::{Path, PathBuf},
};
use tantivy::{
    Index, ReloadPolicy, TantivyDocument, Term,
    query::{BooleanQuery, Query, TermQuery},
    schema::{FAST, Field, IndexRecordOption, STRING, Schema},
};

#[derive(Default, serde::Serialize, serde::Deserialize)]
struct Coverage {
    #[serde(default)]
    folded: bool,
    fields: BTreeMap<String, String>,
    // Only BOX ordinals are recorded. Promoted literals never become search terms.
    common: BTreeMap<String, BTreeSet<usize>>,
}

fn path(prefix: &Path, generation: &[u8; 16], hour: u64) -> PathBuf {
    suffix(
        prefix,
        &format!(".postings.{}", crate::presentation::hex(generation)),
    )
    .join(hour.to_string())
}

pub(crate) fn seal(
    node: &Node,
    branch: u16,
    prefix: &Path,
    live: &OwnedIngress,
    publication: &Publication,
) -> Result<()> {
    let trie = node.trie();
    let route = trie.route(branch)?;
    let source = route.source()?;
    let scope = source.split('/').map(str::to_owned).collect::<Vec<_>>();
    let time = TimeTrie::open(publication.time.clone())?;
    let h = time.header();
    let hour = publication.info.hour;
    let dest = path(prefix, &h.generation, hour);
    // The time trie still excludes this hour. A pre-checkpoint crash can leave
    // an unreachable segment from an earlier attempt to seal it.
    if dest.try_exists()? {
        fs::remove_dir_all(&dest)?;
    }
    let policy = node.effective_policy(&scope)?;
    if policy.get("search_index").and_then(|v| v.as_bool()) == Some(false)
        || policy.contains_key("replication.origin")
    {
        return Ok(());
    }
    let leaf_path = node.root.join(route.leaf_path()?);
    let roots = if leaf_path.try_exists()? {
        trie.branches()
            .select([branch])
            .leaves()?
            .read_roots(&bounded(&leaf_path, 16 << 20)?, live.scope())?
    } else {
        vec![]
    };
    let mut eligible = BTreeMap::new();
    let mut branches = HashMap::new();
    for id in trie.storage_versions(branch)? {
        let def = live.scope().definition(id)?;
        let leaves = roots.iter().find(|root| root.matches_definition(def));
        let mut columns = Vec::new();
        for (ordinal, f) in def.prescription().definition().fields().iter().enumerate() {
            let allowed = def.text_posting_field(ordinal, leaves.map(|r| r.as_ref()));
            *eligible.entry(f.name.clone()).or_insert(true) &= allowed;
            if allowed {
                columns.push((ordinal, f.name.clone()));
            }
        }
        branches.insert(id, columns);
    }
    let mut schema = Schema::builder();
    let high = schema.add_u64_field("rh", FAST);
    let low = schema.add_u64_field("rn", FAST);
    let mut names = BTreeMap::new();
    let mut fields = HashMap::new();
    for (name, _) in eligible.into_iter().filter(|(_, v)| *v) {
        let key = format!("v{}", names.len());
        fields.insert(name.clone(), schema.add_text_field(&key, STRING));
        names.insert(name, key);
    }
    if fields.is_empty() {
        return Ok(());
    }
    let plans: HashMap<_, Vec<_>> = branches
        .into_iter()
        .map(|(id, cols)| {
            (
                id,
                cols.into_iter()
                    .filter_map(|(i, name)| fields.get(&name).map(|f| (i, *f, name)))
                    .collect(),
            )
        })
        .collect();
    let parent = dest.parent().ok_or("Missing postings directory")?;
    // An optional text index must never prevent the primary hour from sealing
    // on a node with a smaller memory allocation.
    let Ok(_budget) = node.memory.reserve(16_000_000) else {
        return Ok(());
    };
    fs::create_dir_all(&dest)?;
    sync_directory(prefix.parent().ok_or("Missing resource directory")?)?;
    let index = Index::create_in_dir(&dest, schema.build())?;
    let mut writer = index.writer_with_num_threads(1, 16_000_000)?;
    let footer = pil_codec::r#box::Box::footer_range(&publication.tail, publication.info.length)?;
    let start = usize::try_from(
        footer
            .start
            .checked_sub(publication.info.offset)
            .ok_or("invalid publication footer")?,
    )?;
    let owner =
        pil_codec::r#box::Box::open_footer(&publication.tail[start..], publication.info.length)?;
    let mut coverage = Coverage {
        folded: true,
        fields: names,
        ..Default::default()
    };
    let mut incomplete = BTreeSet::new();
    live.visit_publication_rows(hour, |i, branch, row| -> Result<()> {
        let columns = plans.get(&branch).ok_or("Missing text posting plan")?;
        let mut doc = TantivyDocument::new();
        doc.add_u64(high, (hour - h.origin) / TIME_HOUR_MS);
        doc.add_u64(low, u32::try_from(i + 1)?.into());
        for (ordinal, field, name) in columns {
            match row.native_value(*ordinal)? {
                NativeValue::Scalar(Value::String(text)) => {
                    let key = pil_codec::text::fold(text);
                    if let Some(&id) = owner.folded_string_ordinals(&key).first() {
                        // Any original spelling identifies this folded group, including
                        // variants which were too rare for storage promotion themselves.
                        coverage.common.entry(name.clone()).or_default().insert(id);
                    } else if key.len() <= 16_384 && !key.contains('\n') {
                        doc.add_text(*field, key.as_ref());
                    } else {
                        incomplete.insert(name.clone());
                    }
                }
                NativeValue::Scalar(Value::Null | Value::Absent) => (),
                _ => {
                    incomplete.insert(name.clone());
                }
            }
        }
        writer.add_document(doc)?;
        Ok(())
    })?;
    coverage.fields.retain(|name, _| !incomplete.contains(name));
    let mut commit = writer.prepare_commit()?;
    commit.set_payload(&serde_json::to_string(&coverage)?);
    commit.commit()?;
    writer.wait_merging_threads()?;
    sync_directory(&dest)?;
    sync_directory(parent)?;
    Ok(())
}

/// Read a complete batch or decline the optimization for this publication.
pub(crate) fn addresses(
    node: &Node,
    prefix: &Path,
    time: &TimeTrie,
    hours: &[u64],
    fields: &[String],
    value: &str,
    equal: bool,
    mut rows: impl FnMut(usize, &data_seeds::TimeLeaf) -> Result<std::ops::Range<usize>>,
) -> Result<Option<Vec<u8>>> {
    const MAX_POINTERS: usize = origin::MAX_BYTES / 8;
    let header = time.header();
    let key = pil_codec::text::fold(value);
    let mut dictionary = None;
    let mut bytes = Vec::new();
    for (i, &hour) in hours.iter().enumerate() {
        let Some(leaf) = time.leaf(hour)? else {
            return Ok(None);
        };
        if leaf.count == 0 {
            continue;
        }
        let rows = rows(i, &leaf)?;
        if rows.is_empty() {
            continue;
        }
        let first = ((hour - header.origin) / TIME_HOUR_MS) << 32 | 1;
        let range = (first + rows.start as u64, first + rows.end as u64);
        let Some(pointers) = lookup(
            prefix,
            &header.generation,
            &leaf,
            range,
            fields,
            &key,
            equal,
            MAX_POINTERS - bytes.len() / 8,
            |ordinals| {
                if dictionary.is_none() {
                    let _guard = node.runtime.lock().map_err(|_| "Trunk writer poisoned")?;
                    let file =
                        fs::File::open(suffix(prefix, node.configuration().storage.suffix()))?;
                    let (footer, length, lease) = crate::publication::footer(&file, &node.memory)?;
                    dictionary = Some((
                        pil_codec::r#box::Box::open_footer_owned(footer, length)?,
                        lease,
                    ));
                }
                let owner = &dictionary.as_ref().unwrap().0;
                if equal {
                    return Ok(owner.folded_string_ordinals(&key).iter().any(|id| ordinals.contains(id)));
                }
                for &id in ordinals {
                    let literal = owner.string(id).ok_or("Missing published BOX string")?;
                    if pil_codec::text::contains(literal, &key) { return Ok(true); }
                }
                Ok(false)
            },
        )?
        else {
            return Ok(None);
        };
        bytes.extend(pointers.into_iter().flat_map(u64::to_le_bytes));
    }
    Ok(Some(bytes))
}

/// Bind sealed address candidates before the ordinary record cursor starts.
/// Live sources are pinned separately and always retain their full selection.
pub(crate) fn narrow(
    node: &Node,
    branch: u16,
    reader: data_seeds::reader::Reader,
    query: &data_seeds::Query,
) -> Result<data_seeds::reader::Reader> {
    let Some(term) = query.text_posting(|f| reader.permits_text_postings(f)) else {
        return Ok(reader);
    };
    if reader.box_string_matches(term.value, term.operation == data_seeds::TextMatch::Equal) {
        return Ok(reader);
    }
    let route = node.trie().route(branch)?;
    let scope = route
        .source()?
        .split('/')
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let policy = node.effective_policy(&scope)?;
    if policy.get("search_index").and_then(|v| v.as_bool()) == Some(false) {
        return Ok(reader);
    }
    let Some(window) = reader.posting_window() else {
        return Ok(reader);
    };
    match policy.get("text_search_strategy").and_then(|v|v.as_str()) {
        Some("direct")=>return Ok(reader),
        Some("deep")=>(),
        _ if reader.prefers_direct_text(query)?=>return Ok(reader),
        _=>(),
    }
    let header = window.time.header();
    let stamp = data_seeds::replication::Window {
        generation: header.generation,
        retained: header.first,
        sealed: header.sealed,
    };
    let result = if let Some(url) = policy.get("replication.origin") {
        node.origin.addresses(
            url.as_str().ok_or("Invalid replication origin")?,
            &route,
            &window,
            term,
        )
    } else {
        let paths = route.event_storage()?;
        let prefix = node.root.join(paths.directory).join(paths.stem);
        addresses(
            node,
            &prefix,
            window.time,
            window.hours,
            &term
                .fields
                .iter()
                .map(|f| (*f).to_owned())
                .collect::<Vec<_>>(),
            term.value,
            term.operation == data_seeds::TextMatch::Equal,
            |i, leaf| Ok(window.rows(i, leaf)?),
        )
    };
    // This index is optional. Missing coverage, index failures, or insufficient
    // candidate memory leave the pinned record reader available for execution.
    if let Ok(Some(bytes)) = result {
        if let Ok(view) = reader.record_pointers(&stamp, &bytes) {
            return Ok(view);
        }
    }
    Ok(reader)
}

fn lookup(
    prefix: &Path,
    generation: &[u8; 16],
    leaf: &data_seeds::TimeLeaf,
    range: (u64, u64),
    fields: &[String],
    value: &str,
    equal: bool,
    remaining: usize,
    mut common_matches: impl FnMut(&BTreeSet<usize>) -> Result<bool>,
) -> Result<Option<Vec<u64>>> {
    let dir = path(prefix, generation, leaf.hour);
    if !dir.try_exists()? {
        return Ok(None);
    }
    let index = Index::open_in_dir(dir)?;
    let meta = index.load_metas()?;
    let coverage: Coverage =
        serde_json::from_str(meta.payload.as_deref().ok_or("Missing posting coverage")?)?;
    if !coverage.folded { return Ok(None); }
    for field in fields {
        if !coverage.fields.contains_key(field)
            || coverage
                .common
                .get(field)
                .map(&mut common_matches)
                .transpose()?
                .unwrap_or(false)
        {
            // An inline substring may also match. Delegate the whole predicate
            // to the leaf-filtered reader, which sees both kinds of value.
            return Ok(None);
        }
    }
    let reader = index
        .reader_builder()
        .reload_policy(ReloadPolicy::Manual)
        .try_into()?;
    let searcher = reader.searcher();
    if searcher.num_docs() != leaf.count {
        return Ok(None);
    }
    let schema = index.schema();
    let mut queries: Vec<Box<dyn Query>> = Vec::with_capacity(fields.len());
    for name in fields {
        let Some(key) = coverage.fields.get(name) else {
            return Ok(None);
        };
        let field: Field = schema.get_field(key)?;
        queries.push(if equal {
            Box::new(TermQuery::new(
                Term::from_field_text(field, value),
                IndexRecordOption::Basic,
            ))
        } else {
            trunk_search_core::substring(field, value).map_err(|e| e.to_string())?
        });
    }
    let query = BooleanQuery::union(queries);
    // Limit retained results even when a common term matches a very large hour.
    let mut out = Vec::new();
    let mut first = range.0;
    while first < range.1 {
        let end = range.1.min(first.saturating_add(131_072));
        let rows = trunk_search_core::addresses(&searcher, &query, &[(first, end)])
            .map_err(|e| e.to_string())?;
        if rows.len() > remaining - out.len() {
            return Ok(None);
        }
        out.extend(rows);
        first = end;
    }
    Ok(Some(out))
}
