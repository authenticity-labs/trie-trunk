//! Paired seal and index-pruning comparison over identical bound revisions.
use ciborium::Value as Data;
use data_seeds::{
    Field, HourIndex, HourIndexBuilder, IndexFields, SeedDefinition, TIME_HOUR_MS as HOUR, doc,
    integrity,
    registration::{
        Packs,
        revision::projection::{IndexedChange, ObjectEquality, Projection},
    },
    statistics::object::{ObjectDepth, ObjectPlacement, ObjectStatistics},
};
use std::{sync::Arc, time::Instant};
use trunk_node::{Node, RegistrationTarget, Result};

const START: u64 = 1_800_000_000_000;
const HOURS: usize = 8;
const ROWS: usize = 256;
#[path = "support/pumps.rs"]
mod pumps;
use pumps::{CLOSED, OPEN, pump_definition, sampled_pumps};
use trunk_node::{DatasetMapping, Destination};

struct Row {
    object: Data,
    pil: Vec<u8>,
}
struct Batch {
    pacs: Vec<Arc<Vec<u8>>>,
    indices: Vec<Arc<Vec<u8>>>,
    pods_bytes: usize,
}
fn rows(def: &SeedDefinition, correlated: bool) -> Result<Vec<Row>> {
    let mut rows = Vec::new();
    for i in 0..HOURS * ROWS {
        let open = (i / ROWS) % 4 == 0;
        let outlet_open = if correlated { open } else { i % 2 == 0 };
        let pos = |value: bool| Data::from(if value { OPEN } else { CLOSED });
        let mut inlet = vec![
            ("position".into(), pos(open)),
            (
                "detail".into(),
                Data::Map(vec![("code".into(), "deep member retained".into())]),
            ),
        ];
        // The last hour includes unresolved, explicit-null and empty child records.
        if i / ROWS == HOURS - 1 && i % 4 != 0 {
            inlet.clear();
        }
        if i / ROWS == HOURS - 1 && i % 4 == 1 {
            inlet.push(("position".into(), Data::Null));
        }
        let mut m = vec![
            (
                "serial".into(),
                Data::Bytes((i as u128 + 1).to_be_bytes().to_vec()),
            ),
            (
                "site".into(),
                Data::from(if i % 2 == 0 { "east" } else { "west" }),
            ),
        ];
        if i / ROWS != HOURS - 1 || i % 4 != 3 {
            m.push(("inlet".into(), Data::Map(inlet)));
        }
        m.push((
            "outlet".into(),
            Data::Map(vec![("position".into(), pos(outlet_open))]),
        ));
        let object = Data::Map(m.clone());
        let mut event = [0; 10];
        event[0] = 0x70;
        event[2] = 0x80;
        event[6..].copy_from_slice(&(i as u32).to_be_bytes());
        let mut pil = def.prescription().dispense();
        pil.set_uint("time", START + (i / ROWS) as u64 * HOUR + (i % ROWS) as u64)?
            .set_byte_string("event_id", &event)?
            .set_uint("revision_id", 1u32)?
            .set_object("object", m)?
            .cap()?;
        rows.push(Row {
            object,
            pil: pil.bytes()?.into_owned(),
        });
    }
    Ok(rows)
}
fn seal(
    scope: &Packs,
    branch: u16,
    envelope: &SeedDefinition,
    placement: &ObjectPlacement,
    projection: &Projection,
    rows: &[Row],
) -> Result<Batch> {
    let mut pacs = Vec::new();
    let mut indices = Vec::new();
    let fields = IndexFields::from_definition(envelope)?;
    let mut decoder = envelope.prescription().decoder();
    for (hour, chunk) in rows.chunks(ROWS).enumerate() {
        let time = START + hour as u64 * HOUR;
        let mut index = HourIndexBuilder::new(time, chunk.len(), fields)?;
        let mut compact = scope.fill(branch, chunk.len())?;
        compact.hour(time)?.header(integrity::HEADER, vec![0; 4])?;
        let mut masks = Vec::with_capacity(chunk.len() * projection.mask_bytes());
        for (i, source) in chunk.iter().enumerate() {
            let leaf = placement.leaf(&source.object)?;
            let row = decoder.read(&source.pil)?;
            let (pil, mask) = projection.factor(&row, leaf)?;
            compact.load(pil)?;
            masks.extend(mask);
            index.append(time + i as u64, leaf)?;
        }
        compact.header("seed.presence", masks)?.seal()?;
        let mut bytes = compact.into_bytes()?;
        integrity::stamp(&mut bytes)?;
        pacs.push(Arc::new(bytes));
        indices.push(Arc::new(index.finish().bytes().to_vec()));
    }
    let mut writer = data_seeds::packs::Writer::new(&[])?;
    for pac in &pacs {
        writer.pack(pac.as_slice())?;
    }
    let pods_bytes = writer.commit()?.bytes.len();
    Ok(Batch {
        pacs,
        indices,
        pods_bytes,
    })
}
// All six changes use the same complete projected state for placement. What
// the producer actually submitted must still be recoverable independently.
fn sparse_changes(
    scope: &Packs,
    branch: u16,
    envelope: &SeedDefinition,
    plan: &ObjectPlacement,
    projection: &Projection,
    projected: &Data,
) -> Result<()> {
    let mut sources = Vec::new();
    let mut expected = Vec::new();
    let detail = Data::Map(vec![("code".into(), "unfactored".into())]);
    for child in [
        None,
        Some(Data::Null),
        Some(Data::Map(vec![])),
        Some(Data::Map(vec![("detail".into(), detail)])),
        Some(Data::Map(vec![("position".into(), Data::Null)])),
        Some(Data::Map(vec![("position".into(), OPEN.into())])),
    ] {
        let mut fields = vec![("serial".into(), Data::Bytes(1u128.to_be_bytes().to_vec()))];
        if let Some(v) = child {
            fields.push(("inlet".into(), v));
        }
        let i = sources.len();
        let mut event = [0; 10];
        event[0] = 0x70;
        event[2] = 0x80;
        event[9] = i as u8;
        let mut pil = envelope.prescription().dispense();
        pil.set_uint("time", START + i as u64)?
            .set_byte_string("event_id", &event)?
            .set_uint("revision_id", i as u32 + 1)?
            .set_object("object", fields.clone())?
            .cap()?;
        sources.push(Row {
            object: projected.clone(),
            pil: pil.bytes()?.into_owned(),
        });
        expected.push(Data::Map(fields));
    }
    let data = seal(scope, branch, envelope, plan, projection, &sources)?;
    let bytes = &data.pacs[0];
    let pack = scope.open_pack(bytes.clone(), 0..bytes.len(), bytes.len())?;
    let leaf = plan.leaf(projected)?;
    assert_ne!(leaf, 0);
    for (i, want) in expected.iter().enumerate() {
        let restored = projection.read_indexed(
            &pack,
            i,
            IndexedChange {
                object: 1u128.to_be_bytes(),
                revision: i as u32 + 1,
                time: START + i as u64,
                leaf,
            },
        )?;
        assert_eq!(&restored.last().unwrap().1, want);
    }
    Ok(())
}
#[test]
fn compare_one_child_to_flat() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let node = Node::install(&temp.path().join("db"), "nested projection comparison")?;
    let document = pump_definition()?;
    let branch = node
        .registration(
            &RegistrationTarget {
                fresh: true,
                cache: "demo".into(),
                service: "lab".into(),
                resource: "pumps".into(),
                resource_type: "pump".into(),
                ..Default::default()
            },
            document.bytes()?,
        )?
        .branch;
    let trie = node.trie();
    let scope = trie.branches().select([branch]).pods()?;
    let envelope = scope.definition(branch)?.clone();
    let object = trie
        .registered()
        .definition(trie.route(branch)?.definition)?;
    let leaves = trie.branches().select([branch]).leaves()?;
    let site = ObjectEquality::new(object.clone(), "site", "east".into())?;
    let predicate = ObjectEquality::new(object.clone(), "inlet.position", OPEN.into())?;
    assert!(ObjectEquality::new(object.clone(), "inlet.detail.code", OPEN.into()).is_err());
    let literal = ObjectEquality::new(object.clone(), r"inlet\.position", "literal key".into())?;
    let dotted = Data::Map(vec![("inlet.position".into(), "literal key".into())]);
    assert!(literal.on_object(&dotted)?);
    assert!(!predicate.on_object(&dotted)?);
    // A high-cardinality child earns no edges just because it is eligible.
    let mut unique = ObjectStatistics::new(object.clone(), ObjectDepth::OneChild);
    for i in 0..ROWS {
        unique.observe(&Data::Map(vec![
            ("site".into(), "east".into()),
            (
                "inlet".into(),
                Data::Map(vec![("position".into(), format!("unique {i}").into())]),
            ),
        ]))?;
    }
    assert_eq!(unique.finish().state_trie.path, ["site"]);
    for correlated in [true, false] {
        let rows = rows(&envelope, correlated)?;
        let mut models = Vec::new();
        for depth in [ObjectDepth::Flat, ObjectDepth::OneChild] {
            let assess = || -> Result<_> {
                let mut stats = ObjectStatistics::new(object.clone(), depth);
                for row in &rows {
                    stats.observe(&row.object)?;
                }
                Ok(stats.finish())
            };
            let profile = assess()?;
            let mut assessment_times = Vec::new();
            for _ in 0..7 {
                let start = Instant::now();
                std::hint::black_box(assess()?);
                assessment_times.push(start.elapsed());
            }
            assessment_times.sort_unstable();
            assert_eq!(profile.records as usize, rows.len());
            let mut writer = leaves.create()?;
            writer.register(branch)?;
            let mut tree = writer.nodes(branch)?;
            let placement =
                ObjectPlacement::prepare(object.clone(), &profile.state_trie, &mut tree)?;
            if depth == ObjectDepth::Flat {
                assert_eq!(profile.state_trie.path, ["site"]);
            } else {
                assert!(
                    ["inlet.position", "outlet.position"].iter().all(|p| profile
                        .state_trie
                        .path
                        .iter()
                        .any(|s| s == p))
                );
            }
            writer.append(&tree)?;
            let bytes = writer.publish()?;
            let tree = leaves.read(&bytes)?;
            let projection = Projection::new(envelope.clone(), object.clone(), tree.clone())?;
            assert_eq!(projection.mask_bytes(), 1);
            models.push((
                placement,
                projection,
                tree,
                bytes.len(),
                profile.state_trie.path,
                assessment_times[3],
            ));
        }
        sparse_changes(
            &scope,
            branch,
            &envelope,
            &models[1].0,
            &models[1].1,
            &rows[0].object,
        )?;
        let mut times = [Vec::new(), Vec::new()];
        for pass in 0..8 {
            for turn in 0..2 {
                let k = (turn + pass) % 2;
                let (plan, projection, tree, leaf_bytes, path, assessment) = &models[k];
                let start = Instant::now();
                let data = seal(&scope, branch, &envelope, plan, projection, &rows)?;
                let elapsed = start.elapsed();
                if pass > 0 {
                    times[k].push(elapsed);
                }
                if pass != 7 {
                    continue;
                }
                // Compare the exact result ordinals to an independent full-object scan.
                let expected: Vec<_> = rows
                    .iter()
                    .enumerate()
                    .filter_map(|(i, r)| predicate.on_object(&r.object).unwrap().then_some(i))
                    .collect();
                let mut found = Vec::new();
                let mut candidates = 0;
                let mut packs_opened = 0;
                let mut scan = predicate.scan(tree)?;
                let mut site_scan = site.scan(tree)?;
                let mut site_candidates = 0;
                let mut site_matches = 0;
                for (hour, (pac, idx)) in data.pacs.iter().zip(&data.indices).enumerate() {
                    let start = START + hour as u64 * HOUR;
                    let index = HourIndex::open(
                        idx.clone(),
                        0..idx.len(),
                        start,
                        IndexFields::from_definition(&envelope)?,
                    )?;
                    for row in site_scan.candidates(&index) {
                        let row = row?;
                        site_candidates += 1;
                        if row.exact || site.on_object(&rows[hour * ROWS + row.ordinal].object)? {
                            site_matches += 1;
                        }
                    }
                    let mut opened = None;
                    for candidate in scan.candidates(&index) {
                        let candidate = candidate?;
                        let (i, time, leaf) = (candidate.ordinal, candidate.time, candidate.leaf);
                        candidates += 1;
                        if opened.is_none() {
                            opened = Some(scope.open_pack(pac.clone(), 0..pac.len(), pac.len())?);
                            packs_opened += 1;
                        }
                        let pack = opened.as_ref().unwrap();
                        let n = hour * ROWS + i;
                        let row = projection.read_indexed(
                            pack,
                            i,
                            IndexedChange {
                                object: (n as u128 + 1).to_be_bytes(),
                                revision: 1,
                                time,
                                leaf,
                            },
                        )?;
                        let restored = &row.iter().find(|(k, _)| k == "object").unwrap().1;
                        assert_eq!(restored, &rows[n].object);
                        if candidate.exact || predicate.on_object(restored)? {
                            found.push(n);
                        }
                    }
                }
                assert_eq!(site_matches, rows.len() / 2);
                assert!(site_candidates >= site_matches);
                if k == 0 {
                    assert_eq!(site_candidates, site_matches);
                } else if path.iter().any(|field| field == "site") {
                    assert!(site_candidates < rows.len());
                } else {
                    assert_eq!(site_candidates, rows.len());
                }
                assert_eq!(found, expected);
                assert_eq!(found.len(), 2 * ROWS);
                if k == 1 {
                    assert!(packs_opened < HOURS && candidates < rows.len());
                }
                times[k].sort_unstable();
                let hour_bytes: usize = data.indices.iter().map(|s| s.len()).sum();
                println!(
                    "correlated={correlated} path={path:?} assess_median_ms={:.3} seal_median_ms={:.3} pods={} leaves={} hour_index={} total={} candidates={candidates} packs={packs_opened} site_candidates={site_candidates} hits={}",
                    assessment.as_secs_f64() * 1000.,
                    times[k][3].as_secs_f64() * 1000.,
                    data.pods_bytes,
                    leaf_bytes,
                    hour_bytes,
                    data.pods_bytes + leaf_bytes + hour_bytes,
                    found.len()
                );
            }
        }
    }
    Ok(())
}

// Isolate representation and factoring while holding scalar values and edge counts fixed.

#[test]
fn roots_publishes_child_paths_and_rebuilds_current_search() -> Result<()> {
    use data_seeds::{TimeTrie, packs::Writer};
    use std::fs;
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().join("node");
    let (mut node, branch) = sampled_pumps(&root)?;
    let source = "demo/lab/pumps/pump";
    let trie = node.trie();
    let route = trie.route(branch)?;
    let scope = trie.branches().select([branch]).pods()?;
    let envelope = scope.definition(branch)?;
    let object = trie.registered().definition(route.definition)?;
    let records = rows(envelope, true)?;
    let mut plain = Writer::new(&[])?;
    for (h, chunk) in records.chunks(ROWS).enumerate() {
        let time = START + h as u64 * HOUR;
        let mut batch = Vec::new();
        let mut pack = scope.fill(branch, ROWS)?;
        pack.hour(time)?.header(integrity::HEADER, vec![0; 4])?;
        for r in chunk {
            batch.extend_from_slice(&(r.pil.len() as u32).to_be_bytes());
            batch.extend_from_slice(&r.pil);
            pack.push_bytes(&r.pil)?;
        }
        pack.seal()?;
        let mut bytes = pack.into_bytes()?;
        integrity::stamp(&mut bytes)?;
        plain.pack(bytes)?;
        node.ingest_batch(branch, &batch, time + ROWS as u64)?;
        if h == 0 {
            let config = node.configuration().clone();
            drop(node);
            node = Node::open_with(&root, config, 64 << 20, time + ROWS as u64)?;
        }
        node.commit(time + HOUR + 900_000)?;
    }
    let uncompressed = plain.commit()?.bytes.len();
    let pods = root.join(route.pods()?.unwrap());
    let leaves = trie.branches().select([branch]).leaves()?;
    let bytes = fs::read(root.join(route.leaf_path()?))?;
    let history = serde_json::to_value(leaves.history(&bytes)?)?;
    let revision = history[0]["revision"].as_u64().unwrap() as usize;
    let nodes = serde_json::to_value(leaves.children(&bytes, revision, 0, 0)?)?;
    assert!(
        nodes["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|n| n["field"].as_str().unwrap().ends_with(".position"))
    );
    let time = TimeTrie::open(Arc::new(fs::read(pods.with_extension("time"))?))?;
    let directory = Arc::new(fs::read(pods.with_extension("rows.indx"))?);
    let tree = leaves.read(&bytes)?;
    let filter = ObjectEquality::new(object, "inlet.position", OPEN.into())?;
    let mut scan = filter.scan(&tree)?;
    let mut count = 0;
    let mut hours = 0;
    let mut hits = 0;
    for h in 0..HOURS {
        let leaf = time.leaf(START + h as u64 * HOUR)?.unwrap();
        let index = HourIndex::open(
            directory.clone(),
            leaf.start as usize * 6..leaf.end as usize * 6,
            leaf.hour,
            IndexFields::from_definition(envelope)?,
        )?;
        let mut touched = false;
        for c in scan.candidates(&index) {
            let c = c?;
            count += 1;
            touched = true;
            if c.exact || filter.on_object(&records[h * ROWS + c.ordinal].object)? {
                hits += 1;
            }
        }
        hours += usize::from(touched);
    }
    assert_eq!(hits, 2 * ROWS);
    assert!(count < records.len() && hours < HOURS);
    let size = fs::metadata(&pods)?.len() as usize;
    println!(
        "published flat payload baseline={uncompressed} compact_pods={size} leaf_bytes={} row_index={} candidate_rows={count} candidate_hours={hours} hits={hits}",
        bytes.len(),
        directory.len()
    );
    assert!(size + bytes.len() + directory.len() < uncompressed);
    // A later sparse revision retains the inlet state without resubmitting it.
    let uuid = uuid::Uuid::from_u128(1);
    let later = START + HOURS as u64 * HOUR;
    let mut event = [0; 10];
    event[0] = 0x70;
    event[2] = 0x80;
    let mut change = envelope.prescription().dispense();
    change
        .set_uint("time", later)?
        .set_uint("revision_id", 2u32)?
        .set_byte_string("event_id", &event)?
        .set_object(
            "object",
            vec![
                ("serial".into(), Data::Bytes(uuid.as_bytes().to_vec())),
                ("site".into(), "inspected Straße".into()),
            ],
        )?
        .cap()?;
    let raw = change.bytes()?;
    let mut batch = (raw.len() as u32).to_be_bytes().to_vec();
    batch.extend_from_slice(&raw);
    node.ingest_batch(branch, &batch, later + 1)?;
    node.commit(later + HOUR + 900_000)?;
    let time = TimeTrie::open(Arc::new(fs::read(pods.with_extension("time"))?))?;
    let leaf = time.leaf(later)?.unwrap();
    let directory = Arc::new(fs::read(pods.with_extension("rows.indx"))?);
    let last = HourIndex::open(
        directory,
        leaf.start as usize * 6..leaf.end as usize * 6,
        later,
        IndexFields::from_definition(envelope)?,
    )?;
    let new_tree = leaves.read(&fs::read(root.join(route.leaf_path()?))?)?;
    let sparse_leaf = last.time_leaf(0)?.1;
    assert_eq!(filter.on_leaf(&new_tree, sparse_leaf)?, Some(true));
    // Check the live publication too. A clean rebuild alone could mask stale
    // Tantivy documents left behind when statistics first promoted the field.
    {
        let index = tantivy::Index::open_in_dir(pods.with_extension("search"))?;
        let text = index.schema().get_field("_text")?;
        let term = tantivy::Term::from_field_text(text, "delivery");
        assert_eq!(index.reader()?.searcher().doc_freq(&term)?, 0);
    }
    drop(node);
    fs::remove_dir_all(pods.with_extension("search"))?;
    let node = Node::open(&root)?;
    let id = uuid.to_string();
    let result = node.history(source, &id, 0, 1 << 48, false)?;
    assert_eq!(
        result["rows"][0]["values"]["object"]["inlet"]["position"],
        OPEN
    );
    assert!(result["rows"][1]["values"]["object"].get("inlet").is_none());
    assert_eq!(
        node.find_objects(source, "inspected")?["ids"],
        serde_json::json!([id])
    );
    assert_eq!(node.browse(source, None, true)?["branch"], branch);
    // Inspect the actual text index, including its catch-all field. A known
    // valve value remains searchable through /pods while neither index field contains it.
    let search = pods.with_extension("search");
    let index = tantivy::Index::open_in_dir(&search)?;
    let schema = index.schema();
    let reader = index.reader()?;
    let searcher = reader.searcher();
    let field_term = |path: &str, value: &str| -> Result<tantivy::Term> {
        let mut term = tantivy::Term::from_field_json_path(schema.get_field("fields")?, path, false);
        term.append_type_and_str(value);
        Ok(term)
    };
    assert_eq!(searcher.doc_freq(&field_term("inlet.position", "delivery")?)?, 0);
    assert_eq!(searcher.doc_freq(&tantivy::Term::from_field_text(schema.get_field("_text")?, "delivery"))?, 0);
    // Site now earns a deeper state position. Its out-of-vocabulary value
    // stays searchable through the state index’s residual postings.
    assert_eq!(searcher.doc_freq(&field_term("site", "inspected")?)?, 0);
    assert_eq!(node.find_objects(source, "site:STRASSE AND inlet.position:DeLiVeRy")?["ids"], serde_json::json!([id]));
    assert_eq!(
        node.find_objects(source, "site:inspected AND inlet.position:delivery")?["ids"],
        serde_json::json!([id])
    );
    assert_eq!(
        node.find_objects(source, "inlet.position:absent OR site:inspected")?["ids"],
        serde_json::json!([id])
    );
    let broad = node.find_objects(source, "site:east AND inlet.position:delivery")?;
    assert_eq!(broad["hasMore"], true);
    for id in broad["ids"].as_array().unwrap() {
        let i = uuid::Uuid::parse_str(id.as_str().unwrap())?.as_u128() - 1;
        assert!(i > 0 && i % 2 == 0 && (i / ROWS as u128) % 4 == 0);
    }
    assert_eq!(node.find_objects(source, "delivery")?["hasMore"], true);
    // No Tantivy reader can open during these requests. Both misses and
    // nonempty capped pages must come from current state postings alone.
    drop(node);
    let node = Node::open(&root)?;
    fs::rename(search.join("meta.json"), search.join("held-meta.json"))?;
    let hits = node.find_objects(source, "fields.inlet.position:delivery")?;
    assert_eq!(hits["hasMore"], true);
    assert_eq!(hits["ids"].as_array().unwrap().len(), 100);
    assert_eq!(hits["rows"].as_array().unwrap().len(), 100);
    assert_eq!(
        node.find_objects(source, "inlet.position:absent")?["ids"],
        serde_json::json!([])
    );
    let both = node.find_objects(
        source,
        "inlet.position:delivery AND outlet.position:maintenance",
    )?;
    assert_eq!(both["ids"], serde_json::json!([]));
    fs::rename(search.join("held-meta.json"), search.join("meta.json"))?;
    if std::env::var_os("TRUNK_KEEP_PUMP_FIXTURE").is_some() {
        println!("Browser fixture {}", tmp.keep().join("node").display());
        return Ok(());
    }
    // New and late revisions update current-state postings by field revision.
    // A value outside the learned vocabulary must also stay out of Tantivy.
    for (hour, revision, value, expected) in [
        (1, 4u32, Data::from("exceptional"), Some("exceptional")),
        (2, 3, Data::from(OPEN), Some("exceptional")),
        (3, 5, Data::Null, None),
    ] {
        let at = later + hour * HOUR;
        let mut pil = envelope.prescription().dispense();
        pil.set_uint("time", at)?
            .set_uint("revision_id", revision)?
            .set_byte_string("event_id", &event)?
            .set_object(
                "object",
                vec![
                    ("serial".into(), Data::Bytes(uuid.as_bytes().to_vec())),
                    ("inlet".into(), Data::Map(vec![("position".into(), value)])),
                ],
            )?
            .cap()?;
        let raw = pil.bytes()?;
        let mut batch = (raw.len() as u32).to_be_bytes().to_vec();
        batch.extend_from_slice(&raw);
        node.ingest_batch(branch, &batch, at + 1)?;
        node.commit(at + HOUR + 900_000)?;
        for term in ["delivery", "exceptional"] {
            let query = format!("site:inspected AND inlet.position:{term}");
            let hits = node.find_objects(source, &query)?;
            assert_eq!(
                hits["ids"].as_array().unwrap().len(),
                usize::from(expected == Some(term))
            );
        }
        reader.reload()?;
        assert_eq!(reader.searcher().doc_freq(&tantivy::Term::from_field_text(schema.get_field("_text")?, "exceptional"))?, 0);
        assert_eq!(reader.searcher().doc_freq(&field_term("inlet.position", "exceptional")?)?, 0);
    }
    // A supplied null stays on the projected leaf when the next change omits it.
    let at = later + 4 * HOUR;
    let mut pil = envelope.prescription().dispense();
    pil.set_uint("time", at)?.set_uint("revision_id", 6u32)?
        .set_byte_string("event_id", &event)?
        .set_object("object", vec![("serial".into(), Data::Bytes(uuid.as_bytes().to_vec())),
                                  ("site".into(), "rechecked".into())])?.cap()?;
    node.ingest(branch, &pil.bytes()?, at + 1)?;
    node.commit(at + HOUR + 900_000)?;
    let time = TimeTrie::open(Arc::new(fs::read(pods.with_extension("time"))?))?;
    let directory = Arc::new(fs::read(pods.with_extension("rows.indx"))?);
    let mut leaf_ids = Vec::new();
    for h in [at - HOUR, at] {
        let slot = time.leaf(h)?.unwrap();
        let index = HourIndex::open(directory.clone(), slot.start as usize * 6..slot.end as usize * 6,
                                     h, IndexFields::from_definition(envelope)?)?;
        leaf_ids.push(index.time_leaf(0)?.1);
    }
    assert_eq!(leaf_ids[0], leaf_ids[1]);
    assert!(new_tree.is_terminal(leaf_ids[1]));
    let null = ObjectEquality::new(trie.registered().definition(route.definition)?, "inlet.position", Data::Null)?;
    assert_eq!(null.on_leaf(&new_tree, leaf_ids[1])?, Some(true));
    drop(node);
    let node = Node::open(&root)?;
    assert_eq!(
        node.find_objects(source, "inlet.position:exceptional")?["ids"],
        serde_json::json!([])
    );
    let history = node.history(source, &id, 0, 1 << 48, false)?;
    let changes = history["rows"].as_array().unwrap();
    assert_eq!(changes.len(), 6);
    assert_eq!(changes[4]["values"]["object"]["inlet"].get("position"), Some(&serde_json::Value::Null));
    assert!(changes[5]["values"]["object"].get("inlet").is_none());
    Ok(())
}



#[test]
fn fresh_object_history_spans_the_first_monthly_model() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let root = temp.path().join("node");
    let mut node = Node::install(&root, "Object observation period")?;
    let branch = node.registration(&RegistrationTarget {
        fresh: true, cache: "demo".into(), service: "lab".into(),
        resource: "pumps".into(), resource_type: "pump".into(), ..Default::default()
    }, pump_definition()?.bytes()?)?.branch;
    let trie = node.trie();
    let route = trie.route(branch)?;
    let path = root.join(route.leaf_path()?);
    let leaves = trie.branches().select([branch]).leaves()?;
    let scope = trie.branches().select([branch]).pods()?;
    let rx = scope.definition(branch)?.prescription();
    let month = 30 * 24 * HOUR;
    for (revision, offset) in [(1u32, 0), (2, month-HOUR), (3, month)] {
        let at = START + offset;
        for id in 1..=32u128 {
            let mut object = vec![("serial".into(), Data::Bytes(id.to_be_bytes().into()))];
            if revision == 1 {
                object.push(("inlet".into(), Data::Map(vec![("position".into(), OPEN.into())])));
            } else if revision == 3 {
                object.push(("site".into(), "inspected".into()));
            }
            let mut entropy = [0; 10];
            entropy[0] = 0x70;
            entropy[2] = 0x80;
            entropy[9] = id as u8;
            let mut pil = rx.dispense();
            pil.set_uint("time", at + id as u64)?.set_byte_string("event_id", &entropy)?
                .set_uint("revision_id", revision)?.set_object("object", object)?.cap()?;
            node.ingest(branch, &pil.bytes()?, at + 32)?;
        }
        node.commit(at + HOUR + 900_000)?;
        let config = node.configuration().clone();
        drop(node);
        node = Node::open_with(&root, config, 64 << 20, at + HOUR + 900_000)?;
        assert_eq!(leaves.read(&std::fs::read(&path)?)?.is_empty(), revision < 3);
    }
    let source = route.source()?;
    let history = node.history(&source, &uuid::Uuid::from_u128(1).to_string(), 0, 1 << 48, false)?;
    let rows = history["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0]["values"]["object"]["inlet"]["position"], OPEN);
    assert!(rows[1]["values"]["object"].get("inlet").is_none());
    assert_eq!(rows[2]["values"]["object"]["site"], "inspected");
    assert!(rows[2]["values"]["object"].get("inlet").is_none());
    let result = node.find_objects(&source, "inlet.position:delivery AND site:inspected")?;
    assert_eq!(result["ids"].as_array().unwrap().len(), 32);
    Ok(())
}

#[test]
fn object_terminals_survive_reordering_a_deep_state_path() -> Result<()> {
    use data_seeds::LeafTrie;

    let fields = ["region", "status", "operation", "source"];
    let mut doc = doc::new("switch").field(
        Field::new("id")
            .r#type("bytes")
            .size(16)
            .annotation("@object"),
    );
    for f in fields {
        doc = doc.field(Field::new(f).r#type("tstr"));
    }
    let def = SeedDefinition::prescribe(&doc.sign()?)?;
    let rows: Vec<Data> = (0..16)
        .map(|bits| {
            Data::Map(
                fields
                    .iter()
                    .enumerate()
                    .map(|(i, &name)| {
                        let v = if bits & (1 << i) == 0 {
                            "left"
                        } else {
                            "right"
                        };
                        (name.into(), v.into())
                    })
                    .collect(),
            )
        })
        .collect();
    let mut stats = ObjectStatistics::new(def.clone(), ObjectDepth::OneChild);
    for _ in 0..512 {
        for r in &rows {
            stats.observe(r)?;
        }
    }
    let mut model = stats.finish().state_trie;
    assert_eq!(model.path.len(), fields.len());
    let mut tree = LeafTrie::new(def.clone());
    let first = ObjectPlacement::prepare(def.clone(), &model, &mut tree)?;
    let ids = rows
        .iter()
        .map(|r| first.leaf(r))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    assert_eq!(
        ids.iter().collect::<std::collections::HashSet<_>>().len(),
        rows.len()
    );
    // All combinations occur in this source. Reassess the same combinations
    // in the opposite order and require exact identity for each complete state.
    model.path.reverse();
    let second = ObjectPlacement::prepare(def, &model, &mut tree)?;
    for (r, id) in rows.iter().zip(ids) {
        assert!(tree.is_terminal(id));
        assert_eq!(second.leaf(r)?, id);
    }
    let last = model.path.last().unwrap();
    let ordinal = tree.field_ordinal(last).unwrap();
    let mut omitted = rows[0].as_map().unwrap().clone();
    omitted.retain(|(k, _)| k.as_text() != Some(last));
    let missing = second.leaf(&Data::Map(omitted.clone()))?;
    omitted.push((last.clone().into(), Data::Null));
    let null = second.leaf(&Data::Map(omitted))?;
    assert_ne!(missing, null);
    assert!(tree.is_terminal(missing) && tree.is_terminal(null));
    assert!(tree.value(missing, ordinal)?.is_none());
    assert!(matches!(
        tree.value(null, ordinal)?,
        Some(pil_codec::api::NativeValue::Scalar(pil_codec::Value::Null))
    ));
    Ok(())
}
