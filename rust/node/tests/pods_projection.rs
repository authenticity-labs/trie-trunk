//! Paired storage experiment. The control uses unfactored revisions and Roots supplies real
//! UUID postings. The trial writes a second, uncompressed BOX in the tempdir.
use ciborium::Value as Data;
use data_seeds::{
    Field, HourIndex, HourIndexBuilder, IndexFields, SeedPackSnapshot, TIME_HOUR_MS as HOUR,
    TimeTrie, doc, integrity,
    statistics::object::{ObjectDepth, ObjectStatistics},
    registration::{
        Packs,
        revision::projection::{IndexedChange, Projection},
    },
};
use std::{collections::BTreeMap, fs, path::Path, sync::Arc};
use trunk_node::{Node, RegistrationTarget, Result};
use trunk_uuid_index::collection::Index;

fn open_hour(scope: &Packs, file: &Path, offset: usize) -> Result<Arc<SeedPackSnapshot>> {
    let bytes = Arc::new(fs::read(file)?);
    let n = pil_codec::pac_envelope::Plain::read_prefix(&bytes[offset..])?.size as usize;
    integrity::verify(&bytes[offset..offset + n])?;
    Ok(scope.open_pack(bytes.clone(), offset..offset + n, bytes.len())?)
}

#[test]
fn indexed_projection_round_trip() -> Result<()> {
    const COUNT: usize = 128;
    const HOUR_START: u64 = 1_800_000_000_000;
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().join("control");
    let node = Node::install(&root, "PODS projection test")?;
    let document = doc::new("meter")
        .field(
            Field::new("serial")
                .r#type("bytes")
                .size(16)
                .annotation("@object"),
        )
        .field(Field::new("region").r#type("tstr"))
        .field(Field::new("status").r#type("tstr"))
        .field(Field::new("note").r#type("tstr"))
        .sign()?;
    let branch = node
        .registration(
            &RegistrationTarget {
                fresh: true,
                cache: "demo".into(),
                service: "lab".into(),
                resource: "meters".into(),
                resource_type: "meter".into(),
                ..Default::default()
            },
            document.bytes()?,
        )?
        .branch;
    let mut rows = Vec::new();
    let registered = node.trie();
    let object = registered.registered().definition(registered.route(branch)?.definition)?;
    let mut statistics = ObjectStatistics::new(object, ObjectDepth::OneChild);
    let mut batch = Vec::new();
    {
        let scope = node.trie().branches().select([branch]).pods()?;
        let rx = scope.definition(branch)?.prescription();
        for revision in [1u32, 7, 3, 2] {
            for meter in 0..COUNT {
                let region = if meter % 2 == 0 {
                    "eastern territory"
                } else {
                    "western territory"
                };
                let status = if revision == 2 {
                    "scheduled inspection"
                } else {
                    "operating normally"
                };
                let mut fields = vec![(
                    "serial".into(),
                    Data::Bytes((meter as u128 + 1).to_be_bytes().to_vec()),
                )];
                if revision == 1 || revision == 2 {
                    fields.push(("region".into(), region.into()));
                }
                fields.push(("status".into(), status.into()));
                if revision == 2 {
                    let note = if meter % 2 == 0 {
                        Data::Null
                    } else {
                        Data::Text(format!("inspection {meter}"))
                    };
                    fields.push(("note".into(), note));
                }
                statistics.observe(&Data::Map(fields.clone()))?;
                let mut event = [0; 10];
                event[0] = 0x70;
                event[2] = 0x80;
                event[6..].copy_from_slice(&(rows.len() as u32).to_be_bytes());
                let mut pil = rx.dispense();
                pil.set_uint("time", HOUR_START + rows.len() as u64)?
                    .set_byte_string("event_id", &event)?
                    .set_uint("revision_id", revision)?
                    .set_object("object", fields)?
                    .cap()?;
                let bytes = pil.bytes()?.into_owned();
                batch.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
                batch.extend_from_slice(&bytes);
                rows.push(bytes);
            }
        }
    }
    node.ingest_batch(branch, &batch, HOUR_START + rows.len() as u64)?;
    node.commit(HOUR_START + 2 * HOUR)?;
    drop(node);

    let node = Node::open(&root)?;
    // Current state spans sparse, out-of-order revisions after reopening the node.
    let sql="SELECT region,COUNT(*) AS n,COUNT(note) AS notes FROM events WHERE status='operating normally' GROUP BY region ORDER BY region";
    let mut plan=data_seeds::language::request(&serde_json::json!({"op":"prepare","text":sql,"fields":["region","status","note"]}))?["plan"].take();
    plan["source"]="current".into();
    let result=node.summary_table(&[branch],0,1,&plan,&serde_json::json!({}))?;
    assert_eq!(result["rows"],serde_json::json!([
        ["eastern territory",{"$integer":"64"},{"$integer":"0"}],
        ["western territory",{"$integer":"64"},{"$integer":"64"}]
    ]));
    let trie = node.trie();
    let route = trie.route(branch)?;
    let pods = root.join(route.pods()?.unwrap());
    let time_path = pods.with_extension("time");
    let times = TimeTrie::open(Arc::new(fs::read(&time_path)?))?;
    let hour = times.leaf(HOUR_START)?.unwrap();
    let scope = trie.branches().select([branch]).pods()?;
    let envelope = scope.definition(branch)?.clone();
    let mut plain = scope.fill(branch, rows.len())?;
    plain
        .hour(HOUR_START)?
        .header(integrity::HEADER, vec![0; 4])?;
    for row in &rows {
        plain.push_bytes(row)?;
    }
    plain.seal()?;
    let mut raw = plain.into_bytes()?;
    integrity::stamp(&mut raw)?;
    let mut box_writer = data_seeds::packs::Writer::new(&[])?;
    box_writer.pack(raw.as_slice())?;
    let plain_path = tmp.path().join("unfactored.pods");
    fs::write(&plain_path, box_writer.commit()?.bytes)?;
    let control = open_hour(&scope, &plain_path, hour.packs as usize)?;
    let object = trie.registered().definition(route.definition)?;
    let leaves = trie.branches().select([branch]).leaves()?;
    let mut writer = leaves.create()?;
    writer.register(branch)?;
    let mut tree = writer.nodes(branch)?;
    let stats = statistics.finish();
    assert_eq!(stats.records as usize, rows.len());
    let path = stats.state_trie.path;
    assert_eq!(path.len(), 2);
    let ord = |i: usize| object.prescription().field_ordinal(&path[i]).unwrap() as u16;
    let mut leaf_ids = BTreeMap::new();
    for (parent, children) in stats.state_trie.edges {
        let parent: String = serde_json::from_str(&parent)?;
        let id = tree.append(0, ord(0), parent.as_bytes().to_vec())?;
        for child in children {
            let child: String = serde_json::from_str(&child)?;
            let leaf = tree.append(id, ord(1), child.as_bytes().to_vec())?;
            leaf_ids.insert((parent.clone(), child), leaf);
        }
    }
    writer.append(&tree)?;
    let leaf_path = tmp.path().join("trial.leaf");
    fs::write(&leaf_path, writer.publish()?)?;
    let projection = Projection::new(
        envelope.clone(),
        object.clone(),
        leaves.read(&fs::read(&leaf_path)?)?,
    )?;
    let index_fields = IndexFields::from_definition(&envelope)?;
    let mut index = HourIndexBuilder::new(HOUR_START, rows.len(), index_fields)?;
    let mut compact = scope.fill(branch, rows.len())?;
    compact
        .hour(HOUR_START)?
        .header(integrity::HEADER, vec![0; 4])?;
    let mut masks = Vec::new();
    // Resolve only the two proposed state fields, in UUID/revision order.
    // All source rows and postings are available at seal. Revision 3 can use
    // revision 2 despite their arrival order. Revision 7 has a genuine gap.
    let posting_file = pods.with_extension("indx");
    let postings = Index::open(fs::File::open(&posting_file)?)?.snapshot();
    let binding = postings.sources().next().unwrap().0;
    let mut by_row = vec![0; control.len()];
    let mut previous = None;
    let mut state = [None, None];
    postings.each(binding, |uuid, revision, address| {
        if previous != Some((uuid, revision - 1)) {
            state = [None, None];
        }
        previous = Some((uuid, revision));
        let i = (address as u32 - 1) as usize;
        let (_, row) = control.revision_object(i).map_err(std::io::Error::other)?;
        let fields = row
            .iter()
            .find(|(k, _)| k == "object")
            .unwrap()
            .1
            .as_map()
            .unwrap();
        for (at, name) in path.iter().enumerate() {
            if let Some((_, v)) = fields.iter().find(|(k, _)| k.as_text() == Some(name)) {
                state[at] = v.as_text().map(str::to_string);
            }
        }
        if let [Some(a), Some(b)] = &state {
            by_row[i] = leaf_ids.get(&(a.clone(), b.clone())).copied().unwrap_or(0);
        }
        Ok(())
    })?;
    for (i, bytes) in rows.iter().enumerate() {
        let leaf = by_row[i];
        let mut decoder = envelope.prescription().decoder();
        let row = decoder.read(bytes)?;
        let (physical, mask) = projection.factor(&row, leaf)?;
        compact.load(physical)?;
        masks.extend(mask);
        index.append(HOUR_START + i as u64, leaf)?;
    }
    compact.header("seed.presence", masks)?.seal()?;
    let mut pac = compact.into_bytes()?;
    integrity::stamp(&mut pac)?;
    let mut container = data_seeds::packs::Writer::new(&[])?;
    container.pack(pac.as_slice())?;
    let trial_path = tmp.path().join("trial.pods");
    fs::write(&trial_path, container.commit()?.bytes)?;
    let time_rows = tmp.path().join("trial.hour-index");
    fs::write(&time_rows, index.finish().bytes())?;

    let pack = open_hour(&scope, &trial_path, hour.packs as usize)?;
    let projection = Projection::new(
        envelope.clone(),
        object,
        leaves.read(&fs::read(&leaf_path)?)?,
    )?;
    let index_bytes = Arc::new(fs::read(&time_rows)?);
    let index = HourIndex::open(
        index_bytes.clone(),
        0..index_bytes.len(),
        HOUR_START,
        index_fields,
    )?;
    let masks = &pack.headers()["seed.presence"];
    assert_eq!(masks.len(), pack.len() * projection.mask_bytes());
    // Count the projected state in the time index, then use the mask to
    // distinguish changes that actually supplied region. Unknown leaves
    // remain undecided and must not be counted as negative matches.
    let pair = if path[0] == "region" {
        ("eastern territory", "operating normally")
    } else {
        ("operating normally", "eastern territory")
    };
    let eastern = leaf_ids[&(pair.0.into(), pair.1.into())];
    let mut projected = 0;
    let mut supplied = 0;
    let mut unresolved = 0;
    let region = trie
        .registered()
        .definition(route.definition)?
        .prescription()
        .field_ordinal("region")
        .unwrap();
    for i in 0..pack.len() {
        let (_, leaf) = index.time_leaf(i)?;
        if leaf == 0 {
            unresolved += 1;
        }
        if leaf == eastern {
            projected += 1;
            let mask = &masks[i * projection.mask_bytes()..];
            if mask[region / 8] & (1 << (region % 8)) != 0 {
                supplied += 1;
            }
        }
    }
    assert_eq!((projected, supplied, unresolved), (COUNT, COUNT / 2, COUNT));
    let mut covered = 0;
    let verify = |uuid, rev, addr: u64| -> Result<bool> {
        let i = (addr as u32 - 1) as usize;
        let (time, leaf) = index.time_leaf(i)?;
        let start = i * projection.mask_bytes();
        let mask = &masks[start..start + projection.mask_bytes()];
        let read = projection.read(
            &pack,
            i,
            IndexedChange {
                object: uuid,
                revision: rev,
                time,
                leaf,
            },
            mask,
        )?;
        assert_eq!(read, control.revision_object(i)?.1);
        let raw = pack.stored_object(i)?;
        assert!(raw.iter().all(|(n, _)| n == "event_id" || n == "object"));
        if let Some((_, payload)) = raw.iter().find(|(n, _)| n == "object") {
            assert!(
                payload
                    .as_map()
                    .unwrap()
                    .iter()
                    .all(|(k, _)| k.as_text() != Some("serial"))
            );
        }
        Ok(raw.len() == 1 && raw[0].0 == "event_id")
    };
    // Known UUID lookup, then the bulk traversal used to test search rebuild input.
    let uuid = 42u128.to_be_bytes();
    assert!(verify(uuid, 1, postings.get(binding, uuid, 1)?.unwrap())?);
    let mut seen = vec![false; pack.len()];
    postings.each(binding, |uuid, revision, address| {
        let i = (address as u32 - 1) as usize;
        assert!(!std::mem::replace(&mut seen[i], true));
        if verify(uuid, revision, address).map_err(|e| std::io::Error::other(e.to_string()))? {
            covered += 1;
        }
        Ok(())
    })?;
    assert!(seen.into_iter().all(|v| v));
    assert_eq!(covered, 2 * COUNT);
    let bytes = |p: &Path| -> Result<u64> { Ok(fs::metadata(p)?.len()) };
    let shared = bytes(&posting_file)? + bytes(&time_path)?;
    let baseline = bytes(&plain_path)? + shared;
    let trial = bytes(&trial_path)? + shared + bytes(&time_rows)? + bytes(&leaf_path)?;
    assert!(trial < baseline);
    println!(
        "rows={} event-id-only={covered} control_pods={} trial_pods={} presence_in_trial={} leaf={} hourly_rows={} uuid_index={} time={} control_total={baseline} trial_total={trial}",
        pack.len(),
        bytes(&plain_path)?,
        bytes(&trial_path)?,
        masks.len(),
        bytes(&leaf_path)?,
        bytes(&time_rows)?,
        bytes(&posting_file)?,
        bytes(&time_path)?
    );
    Ok(())
}
