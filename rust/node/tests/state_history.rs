//! A change in distribution can reverse a measured path within the same RX.
use data_seeds::{
    Compare, HourIndex, IndexFields, Predicate, Query, SeedDefinition, TIME_HOUR_MS as HOUR,
    ports::{Candidate, Limits, format::Event, import::Mapping},
    statistics::Statistics,
};
use serde_json::json;
use std::{
    fs,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use trunk_node::{Destination, Node, Result};

#[test]
fn reviewed_scalar_layout_preserves_leaf_ids_across_a_path_reversal() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let root = temp.path().join("state");
    let mut node = Node::install(&root, "State")?;
    fs::write(root.join("trunk.conf"), "version = 1\n[policy]\nsearch_index = false\n")?;
    let mapping: Mapping = serde_json::from_value(json!({
        "name":"reading","time_field":"time","time_format":"unix_ms",
        "fields":[{"name":"time","kind":"uint","size":6},
                  {"name":"region","kind":"tstr","size":0,"enum_mode":"scalar"},
                  {"name":"sensor","kind":"tstr","size":0,"enum_mode":"scalar"}]
    }))?;
    let plan = mapping.prepare()?;
    let doc = &plan.document;
    let def = SeedDefinition::prescribe(doc)?;
    let branch = node.register_fresh(
        &Destination {
            cache: "local".into(),
            service: "lab".into(),
            resource: "readings".into(),
            resource_type: "reading".into(),
            file: "reading.rx".into(),
        },
        doc.bytes()?,
    )?;
    let first = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as u64 / HOUR * HOUR;
    const MONTH: u64 = 30 * 24 * HOUR;
    let mut index_ends = Vec::new();
    for phase in 0..3 {
        let hour = first + phase * MONTH;
        let mut batch = Vec::new();
        let mut source = String::new();
        let mut mapped = Statistics::default();
        for i in 0..160 {
            let row = if phase >= 1 && i >= 80 {
                json!({"time":hour+i,"sensor":"this second sensor has a substantially longer name"})
            } else {
                json!({"time":hour+i,"region":"eastern region","sensor":"meter"})
            };
            let line = row.to_string();
            let event = Event::json(line.as_bytes())?;
            mapped.observe_mapped(&event, &mapping)?;
            let (_, pil) = plan.encode_event(&event, [0; 10])?;
            batch.extend_from_slice(&(pil.len() as u32).to_be_bytes());
            batch.extend_from_slice(&pil);
            source.push_str(&line);
            source.push('\n');
        }
        let sample = Candidate::read(source.as_bytes(), Limits::default())?
            .statistics
            .unwrap();
        let reviewed = mapped.for_mapping(&mapping);
        // Both see the same input frequencies. Placement prices the reviewed scalar
        // widths after the author rejects the inferred enums.
        for field in ["region", "sensor"] {
            assert_eq!(serde_json::to_value(&sample.fields[field])?, serde_json::to_value(&reviewed.fields[field])?);
        }
        assert_eq!(
            reviewed.state_trie.path,
            if phase == 0 {
                ["region", "sensor"]
            } else {
                ["sensor", "region"]
            }
        );
        assert_eq!(node.ingest_batch(branch, &batch, hour + 180)?, 160);
        let configuration = node.configuration().clone();
        drop(node);
        node = Node::open_with(&root, configuration, 64 << 20, hour + 180)?;
        node.commit(hour + HOUR + 900_000)?;
        let route = node.trie();
        let base = route.route(branch)?.event_storage()?;
        let index = root.join(base.directory).join(format!("{}.indx", base.stem));
        index_ends.push(usize::try_from(fs::metadata(index)?.len())?);
    }
    let trie = node.trie();
    let route = trie.route(branch)?;
    let base = route.event_storage()?;
    let file = Arc::new(fs::read(
        root.join(base.directory)
            .join(format!("{}.indx", base.stem)),
    )?);
    // Only the modeled hours have a shape column, so segment lengths can differ.
    let fields = IndexFields::from_definition(&def)?;
    let fresh = HourIndex::open(file.clone(), 0..index_ends[0], first, fields)?;
    for row in 0..160 { assert_eq!(fresh.time_leaf(row)?.1, 0); }
    let old = HourIndex::open(file.clone(), index_ends[0]..index_ends[1], first + MONTH, fields)?;
    let new = HourIndex::open(file.clone(), index_ends[1]..index_ends[2], first + 2 * MONTH, fields)?;
    let fallback = old.time_leaf(159)?.1;
    assert_ne!(fallback, 0);
    let (_, original) = old.time_leaf(0)?;
    assert_ne!(original, 0);
    assert_eq!(new.time_leaf(0)?.1, original);
    assert_ne!(new.time_leaf(159)?.1, original);
    let leaves = trie.branches().select([branch]).leaves()?;
    let stored = fs::read(root.join(route.leaf_path()?))?;
    let history = serde_json::to_value(leaves.history(&stored)?)?;
    assert_eq!(history.as_array().unwrap().len(),2);
    let tree=leaves.read(&stored)?;
    for id in [original,fallback,new.time_leaf(159)?.1] { assert!(tree.is_terminal(id)); }
    assert!(history[0]["nodes"].as_u64() > history[1]["nodes"].as_u64());
    let mut hit = node.query(
        branch,
        first,
        first + 2 * MONTH + HOUR,
        Query::new().filter(Predicate::compare("region", Compare::Eq, "eastern region")),
    )?;
    assert_eq!(hit.fetch(500)?.len(), 320);
    for (at, expected_reads) in [(first, 160), (first + MONTH, 80), (first + 2 * MONTH, 0)] {
        let mut miss = node.query(branch, at, at + HOUR, Query::new().filter(
            Predicate::Not(Box::new(Predicate::compare("sensor", Compare::Ne, "sensor outside the model")))
        ))?;
        assert!(miss.fetch(500)?.is_empty());
        assert_eq!(miss.scanned, expected_reads);
    }
    Ok(())
}
