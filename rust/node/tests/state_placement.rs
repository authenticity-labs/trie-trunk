//! Compare two physical layouts of identical PILs, including rows for which
//! neither of the two factored fields is present.
use data_seeds::{
    Compare, Predicate, Query, TIME_HOUR_MS as HOUR,
    ports::{Candidate, Limits, format::Event, import::Mapping},
    statistics::Statistics,
};
use serde_json::json;
use std::{
    fs,
    time::{SystemTime, UNIX_EPOCH},
};
use trunk_node::{Node, Result, Storage};

#[test]
fn correlated_pair_beats_the_strongest_isolated_field() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path().join("state");
    let node = Node::install_with(&root, "State", Storage::Pack)?;
    // Isolate the two State Trie layouts. An origin text index would also
    // prune whichever text field each layout leaves outside its trie.
    fs::write(root.join("trunk.conf"), "version = 1\n[policy]\nsearch_index = false\n")?;
    let mapping: Mapping = serde_json::from_value(json!({
        "name":"reading","time_field":"time","time_format":"unix_ms","fields":[
            {"name":"time","kind":"uint","size":6},{"name":"archive","kind":"tstr","size":0,"enum_mode":"scalar"},
            {"name":"region","kind":"tstr","size":0,"enum_mode":"scalar"},{"name":"sensor","kind":"tstr","size":0,"enum_mode":"scalar"}]
    }))?;
    let plan = mapping.prepare()?;
    let hour = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as u64 / HOUR * HOUR - HOUR;
    let mut batch = Vec::new();
    let mut source = String::new();
    let mut reviewed = Statistics::default();
    for i in 0..512 {
        let row = match i % 4 {
            0 | 2 => json!({"time":hour+i,"archive":"cold archive partition"}),
            1 => json!({"time":hour+i,"region":"western territory","sensor":"pressure sensor A"}),
            _ => json!({"time":hour+i,"region":"eastern territory","sensor":"pressure sensor B"}),
        };
        let line = row.to_string();
        let event = Event::json(line.as_bytes())?;
        reviewed.observe_mapped(&event, &mapping)?;
        let (_, pil) = plan.encode_event(&event, [0; 10])?;
        batch.extend_from_slice(&(pil.len() as u32).to_be_bytes());
        batch.extend_from_slice(&pil);
        source.push_str(&line);
        source.push('\n');
    }
    let inferred = Candidate::read(source.as_bytes(), Limits::default())?
        .statistics
        .unwrap();
    assert_eq!(inferred.state_trie.path, ["archive"]);
    let stats = reviewed.for_mapping(&mapping);
    assert_eq!(stats.state_trie.path, ["region", "sensor"]);
    assert_eq!(stats.placement_estimate.root_rows_lower_bound, 256);
    assert_eq!(stats.placement_estimate.child_rows_lower_bound, 254);
    let register = |resource: &str, sample: &str| -> Result<u16> {
        let destination = trunk_node::Destination {cache:"local".into(), service:"lab".into(),
            resource:resource.into(),resource_type:"reading".into(),file:"reading.rx".into()};
        let token = node.upload(destination,mapping.clone(),sample.len() as u64)?;
        node.append(&token,0,sample.as_bytes())?;
        Ok(node.sample(&token)?["branch"].as_u64().unwrap() as u16)
    };
    let archive_sample = source.lines().filter(|line| line.contains("cold archive partition")).collect::<Vec<_>>().join("\n");
    let previous = register("previous", &archive_sample)?;
    let automatic = register("automatic", &source)?;
    for branch in [previous, automatic] {
        assert_eq!(node.ingest_batch(branch, &batch, hour + 512)?, 512);
    }
    node.commit(hour + HOUR + 900_000)?;
    drop(node);
    let node = Node::open(&root)?;
    let mut scans = Vec::new();
    for branch in [previous, automatic] {
        let trie = node.trie();
        let route = trie.route(branch)?;
        let paths = route.event_storage()?;
        let bytes = |ext: &str| {
            fs::metadata(
                root.join(&paths.directory)
                    .join(format!("{}.{ext}", paths.stem)),
            )
            .map(|m| m.len())
        };
        let leaf = fs::metadata(root.join(route.leaf_path()?))?.len();
        // Negated inequalities exercise the state-only classifier. Positive
        // text equalities can also be pruned by the all-field shape directory.
        let where_west = Predicate::Not(Box::new(Predicate::compare("region", Compare::Ne, "western territory")));
        let mut hit = node.query(branch, hour, hour + HOUR, Query::new().filter(where_west))?;
        let rows = hit.fetch(512)?.objects()?;
        assert_eq!(rows.len(), 128);
        assert!(rows.iter().all(|r| {
            r.iter()
                .any(|(n, v)| n == "sensor" && v.as_text() == Some("pressure sensor A"))
        }));
        let mut archive = node.query(
            branch,
            hour,
            hour + HOUR,
            Query::new().filter(Predicate::Not(Box::new(Predicate::compare(
                "archive", Compare::Ne, "warm archive partition",
            )))),
        )?;
        assert!(archive.fetch(512)?.is_empty());
        scans.push((hit.scanned, archive.scanned));
        println!(
            "{}: .packs={} .indx={} .leaf={} matched={} region_scans={} archive_miss_scans={}",
            paths.directory,
            bytes("packs")?,
            bytes("indx")?,
            leaf,
            rows.len(),
            hit.scanned,
            archive.scanned
        );
    }
    assert_eq!(scans, [(512, 256), (384, 512)]);
    Ok(())
}

#[test]
fn imported_text_shapes_prune_across_sealed_hours_after_restart() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path().join("node");
    let node = Node::install_with(&root, "Shapes", Storage::Browse)?;
    fs::write(root.join("trunk.conf"), "version = 1\n[policy]\ntext_search_strategy = \"direct\"\n")?;
    let mut spec = json!({
        "name":"reading","time_field":"time","time_format":"unix_ms","fields":[
            {"name":"time","kind":"uint","size":6},
            {"name":"region","kind":"tstr","size":0},
            {"name":"label","kind":"tstr","size":0,"enum_mode":"scalar"},
            {"name":"note","kind":"tstr","size":0,"enum_mode":"scalar"},
            {"name":"detail","kind":"tstr","size":0,"enum_mode":"scalar"},
            {"name":"count","kind":"uint","size":2},{"name":"context","kind":"any","size":0},
            {"name":"last_only","kind":"tstr","size":0,"enum_mode":"scalar"}]
    });
    let fields = spec["fields"].as_array_mut().unwrap();
    // Keep the final-only field after ordinal 255 in the persisted Definition.
    let last = fields.pop().unwrap();
    for i in 0..292 {
        fields.push(json!({"name":format!("reading_{i:03}"),"kind":"uint","size":2,"enum_mode":"scalar"}));
    }
    fields.push(last);
    let mapping: Mapping = serde_json::from_value(spec)?;
    let from = 1_704_067_200_000;
    let mut input = String::new();
    for hour in 0..2 {
        for i in 0..128 {
            let mut row = json!({"time":from + hour * HOUR + i, "region":if i%2==0 {"east"} else {"west"}});
            for field in 0..292 {
                row[format!("reading_{field:03}")] = json!(hour * 128 + i);
            }
            row["note"] = json!(format!("reference-{i}"));
            row["detail"] = json!(format!("detail-{i}"));
            if i % 4 == 0 { row["count"] = json!(i); }
            if i % 8 == 0 { row["context"] = json!({"ordinal":i}); }
            if hour == 1 && i == 127 { row["last_only"] = json!("Z-final"); }
            match i % 8 {
                0 => (),
                1 => row["label"] = serde_json::Value::Null,
                2 => row["label"] = json!(""),
                3..=5 => row["label"] = json!(format!("Alpha {i}")),
                _ => row["label"] = json!(format!("Beta {i}")),
            }
            input.push_str(&row.to_string());
            input.push('\n');
        }
    }
    let target = |resource: &str| trunk_node::Destination {cache:"local".into(),service:"sensors".into(),
        resource:resource.into(),resource_type:"reading".into(),file:"reading.rx".into()};
    let sample = Candidate::read(input.as_bytes(), data_seeds::ports::profile_limits())?;
    assert!(sample.complete);
    assert_eq!(sample.records, 256);
    let evidence = &sample.statistics.as_ref().unwrap().fields["last_only"];
    assert_eq!((evidence.absent, evidence.null, evidence.valued), (255, 0, 1));
    let upload = |resource: &str| -> Result<String> {
        let token = node.upload(target(resource), mapping.clone(), input.len() as u64)?;
        let mut offset = 0;
        for chunk in input.as_bytes().chunks(64 * 1024) {
            offset = node.append(&token, offset, chunk)?;
        }
        Ok(token)
    };
    let sampled = node.sample(&upload("sample")?)?;
    assert_eq!(sampled["published_records"], 0);
    let token = upload("readings")?;
    let receipt = node.import(&token)?;
    assert_eq!(receipt["statistics"], sampled["statistics"]);
    let fields: Vec<_> = mapping.fields.iter().map(|field| &field.name).collect();
    assert_eq!(fields.len(), 300);
    assert_eq!(receipt["statistics"]["shape_fields"], json!(fields));
    assert_eq!(receipt["statistics"]["fields"].as_object().unwrap().len(), 300);
    assert_eq!(receipt["statistics"]["fields"]["last_only"]["absent"], 255);
    assert_eq!(receipt["published_records"], 256);
    let branch = u16::try_from(receipt["branch"].as_u64().unwrap())?;
    drop(node);
    let node = Node::open(&root)?;
    let prefix = |text:&str| Predicate::Prefix {field:"label".into(),text:text.into(),verbatim:false};
    let run = |predicate| -> Result<(usize,usize)> {
        let mut cursor = node.query(branch, from, from+2*HOUR, Query::new().filter(predicate))?;
        let rows = cursor.fetch(512)?;
        Ok((rows.len(), cursor.scanned))
    };
    assert_eq!(run(Predicate::IsPresent("last_only".into()))?, (1, 1));
    assert_eq!(run(Predicate::IsPresent("count".into()))?, (64, 64));
    assert_eq!(run(Predicate::IsPresent("context".into()))?, (32, 32));
    assert_eq!(run(Predicate::Prefix {field:"detail".into(), text:"z".into(), verbatim:false})?, (0, 0));
    assert_eq!(run(prefix("z"))?, (0, 0));
    assert_eq!(run(prefix("ALPh"))?, (96, 96));
    assert_eq!(run(Predicate::IsAbsent("label".into()))?.0, 32);
    assert_eq!(run(Predicate::IsNull("label".into()))?.0, 32);
    assert_eq!(run(Predicate::compare("label", Compare::Eq, ""))?.0, 32);
    assert_eq!(run(Predicate::Or(vec![prefix("z"),Predicate::compare("region",Compare::Eq,"east")]))?.0,128);
    Ok(())
}

#[test]
fn onboarding_factors_every_profitable_depth_and_prunes_after_restart() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let root = temp.path().join("deep");
    let node = Node::install(&root, "Deep state")?;
    let hour = 1_700_002_800_000;
    let mut source = String::new();
    let fields = ["region", "level", "outcome", "operation", "service"];
    for i in 0..16384 {
        let mut row = json!({"time":hour+i,"sequence":i});
        for (bit, field) in fields.iter().enumerate() {
            row[*field] = json!(if i & (1 << bit) == 0 { "left" } else { "right" });
        }
        source.push_str(&row.to_string());
        source.push('\n');
    }
    let mut imported = None;
    for op in ["sample", "import"] {
        let destination = trunk_node::Destination {
            cache: "local".into(),
            service: "lab".into(),
            resource: op.into(),
            resource_type: "event".into(),
            file: "event.rx".into(),
        };
        let mapping: trunk_node::DatasetMapping =
            serde_json::from_value(json!({"time_field":"time","time_format":"unix_ms"}))?;
        let token = node.upload(destination, mapping, source.len() as u64)?;
        for (index, chunk) in source.as_bytes().chunks(128 * 1024).enumerate() {
            node.append(&token, (index * 128 * 1024) as u64, chunk)?;
        }
        let receipt = if op == "sample" {
            node.sample(&token)?
        } else {
            node.import(&token)?
        };
        let path = receipt["statistics"]["state_trie"]["path"]
            .as_array()
            .unwrap();
        assert_eq!(path.len(), fields.len());
        assert!(fields.iter().all(|field| path.contains(&json!(field))));
        if op == "import" {
            imported = Some((
                receipt["branch"].as_u64().unwrap() as u16,
                path.last().unwrap().as_str().unwrap().to_owned(),
            ));
        }
    }
    drop(node);
    let node = Node::open(&root)?;
    let (branch, last) = imported.unwrap();
    let predicate = Predicate::Not(Box::new(Predicate::compare(&last, Compare::Ne, "right")));
    let mut cursor = node.query(branch, hour, hour + HOUR, Query::new().filter(predicate))?;
    let mut sequences = Vec::new();
    loop {
        let page = cursor.fetch(256)?.objects()?;
        if page.is_empty() {
            break;
        }
        for row in page {
            let value = row
                .iter()
                .find(|(k, _)| k == "sequence")
                .unwrap()
                .1
                .as_integer()
                .unwrap();
            sequences.push(i64::try_from(value).unwrap());
        }
    }
    let bit = fields.iter().position(|&f| f == last).unwrap();
    let expected: Vec<_> = (0..16384).filter(|i| i & (1 << bit) != 0).collect();
    assert_eq!(sequences, expected);
    assert_eq!(cursor.scanned, 8192);
    Ok(())
}
