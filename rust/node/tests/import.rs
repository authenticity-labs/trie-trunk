use data_seeds::{
    Query, TIME_HOUR_MS as HOUR,
    ports::import::{Column, Mapping},
};
use trunk_node::{Destination, Node};

#[test]
fn new_local_node_imports_unordered_history_and_reopens_without_an_origin() { imported_history("jsonl"); }
#[test]
fn csv_import_uses_the_same_durable_publication_summaries_and_queries() { imported_history("delimited"); }
#[test]
fn xml_import_uses_the_same_durable_publication_summaries_and_queries() { imported_history("xml"); }
fn imported_history(format:&str) {
    let root = std::env::temp_dir().join(format!("trunk-port-{format}-{}", std::process::id()));
    struct Clean(std::path::PathBuf);
    impl Drop for Clean {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let _clean = Clean(root.clone());
    let node = std::sync::Arc::new(Node::install(&root, "Offline").unwrap());
    let destination = || Destination {
        cache: "local".into(),
        service: "lab".into(),
        resource: "import".into(),
        resource_type: "sample".into(),
        file: "sample.rx".into(),
    };
    let mapping = Mapping { log:false, format: data_seeds::ports::format::Profile{kind:format.into(),record:"/events/event".into(),..Default::default()}, name: "sample".into(),
        time_field: "timestamp".into(),
        time_format: "unix_ms".into(),
        fields: vec![
            Column {
                name: "timestamp".into(),
                kind: "uint".into(),
                size: 6,
                summarize: false, ..Default::default()
            },
            Column {
                name: "duration".into(),
                kind: "uint".into(),
                size: 2,
                summarize: true, ..Default::default()
            },
            Column {
                name: "message".into(),
                kind: "tstr".into(),
                size: 20,
                summarize: false, ..Default::default()
            },
        ],
    };
    let hour = 1_700_000_000_000 / HOUR * HOUR;
    let input = [hour + 2 * HOUR, hour, hour + HOUR]
        .iter()
        .map(|time| if format=="delimited"{format!("{time},42,\"hello\nworld\"\n")}else if format=="xml"{format!("<event><timestamp>{time}</timestamp><duration>42</duration><message>hello</message></event>")}else{format!("{{\"timestamp\":{time},\"duration\":42,\"message\":\"hello\"}}\n")})
        .collect::<String>();
    let input=if format=="delimited"{format!("timestamp,duration,message\n{input}")}else if format=="xml"{format!("<events>{input}</events>")}else{input};
    let token = node
        .upload(destination(), mapping.clone(), input.len() as u64)
        .unwrap();
    for (i, chunk) in input.as_bytes().chunks(13).enumerate() {
        node.append(&token, (i * 13) as u64, chunk).unwrap();
    }
    node.start_import(token.clone()).unwrap();
    node.cancel(&token).unwrap(); // A delayed staging cancellation cannot withdraw an accepted import.
    let deadline=std::time::Instant::now();
    let result=loop {
        let progress=node.progress(&token).unwrap();
        if progress["done"]==true {assert!(progress["error"].is_null(),"{progress}");break progress["result"].clone();}
        assert!(deadline.elapsed()<std::time::Duration::from_secs(10));
        std::thread::sleep(std::time::Duration::from_millis(5));
    };
    assert_eq!(result["count"], 3);
    let branch = result["branch"].as_u64().unwrap() as u16;
    assert_eq!(
        node.query(branch, hour, hour + 3 * HOUR, Query::default())
            .unwrap()
            .fetch(10)
            .unwrap()
            .len(),
        3
    );
    assert_eq!(
        node.summaries(
            &[branch],
            hour,
            hour + 3 * HOUR,
            300_000,
            "duration",
            &data_seeds::Predicate::All
        )
        .unwrap()["summary"]["count"],
        3
    );
    drop(node);
    let node = Node::open(&root).unwrap();
    assert_eq!(
        node.query(branch, hour, hour + 3 * HOUR, Query::default())
            .unwrap()
            .fetch(10)
            .unwrap()
            .len(),
        3
    );
    let before = std::fs::read(root.join("trunk.trie")).unwrap();
    let input:&[u8]=match format{
        "delimited"=>b"timestamp,duration,message\n1700000000000,999999999,no\n",
        "xml"=>b"<events><event><timestamp>1700000000000</timestamp><duration>999999999</duration><message>no</message></event></events>",
        _=>b"{\"timestamp\":1700000000000,\"duration\":999999999,\"message\":\"no\"}\n",
    };
    let token = node
        .upload(destination(), mapping, input.len() as u64)
        .unwrap();
    node.append(&token, 0, input).unwrap();
    assert!(node.import(&token).is_err());
    assert_eq!(std::fs::read(root.join("trunk.trie")).unwrap(), before);
    drop(node);
    let output=std::process::Command::new(env!("CARGO_BIN_EXE_trunk"))
        .args(["beds","query","--dir",root.to_str().unwrap(),"--scope","local/lab/import/sample","--from",&hour.to_string(),"--to",&(hour+3*HOUR).to_string(),"--sql","SELECT duration, COUNT(*) AS total FROM events GROUP BY duration","--json"])
        .output().unwrap();
    assert!(output.status.success(),"{}",String::from_utf8_lossy(&output.stderr));
    let row:serde_json::Value=serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(row["total"]["$integer"],"3","{row}");
}

#[test]
fn full_import_validation_rejects_unseen_float_narrowing() {
    let mapping=Mapping{log:false,format:Default::default(),name:"measurement".into(),time_field:"time".into(),time_format:"unix_ms".into(),fields:vec![
        Column{name:"time".into(),kind:"uint".into(),size:6,summarize:false, ..Default::default()},
        Column{name:"value".into(),kind:"float".into(),size:4,summarize:false, ..Default::default()},
    ]};
    let plan=mapping.prepare().unwrap();
    assert!(plan.encode(br#"{"time":1700000000000,"value":1.5}"#,[0;10]).is_ok());
    assert!(plan.encode(br#"{"time":1700000000000,"value":1.0000000001}"#,[0;10]).is_err());
    assert!(plan.encode(br#"{"time":1700000000000,"value":1e300}"#,[0;10]).is_err());
}

#[test]
fn import_with_no_measured_edges_fails_before_registration() -> trunk_node::Result<()> {
    let temp = tempfile::tempdir()?;
    let root = temp.path().join("node");
    let node = Node::install(&root, "State")?;
    let mapping: Mapping = serde_json::from_value(serde_json::json!({
        "name":"reading", "time_field":"t", "time_format":"unix_ms",
        "fields":[{"name":"t","kind":"uint","size":6},{"name":"depth","kind":"float","size":8}]
    }))?;
    let source = b"{\"t\":1700000000000,\"depth\":12.5}\n";
    let destination = Destination {
        cache: "demo".into(), service: "lab".into(), resource: "readings".into(),
        resource_type: "reading".into(), file: "reading.rx".into(),
    };
    let token = node.upload(destination, mapping, source.len() as u64)?;
    node.append(&token, 0, source)?;
    assert!(node.import(&token).unwrap_err().to_string().contains("no measurable state edges"));
    assert!(node.trie().definitions()?.resources().is_empty());
    assert!(!root.join("demo/lab/readings").exists());
    Ok(())
}

#[test]
fn validated_import_installs_measured_prefixes_before_the_first_hour() -> trunk_node::Result<()> {
    use data_seeds::{Compare, Predicate};
    let dir = tempfile::tempdir()?;
    let root = dir.path().join("node");
    let node = Node::install(&root, "State")?;
    let hour = 1_700_000_000_000 / HOUR * HOUR;
    let mapping: Mapping = serde_json::from_value(serde_json::json!({
        "name":"observations", "time_field":"time", "time_format":"unix_ms",
        "fields":[{"name":"time","kind":"uint","size":6},
                  {"source":"area","name":"region","kind":"tstr","size":0},
                  {"name":"sensor","kind":"uint","size":2}]
    }))?;
    let mut data = String::new();
    for i in 0..1401 {
        let area = if i == 1400 {
            "rare"
        } else if i % 2 == 0 {
            "eastern region"
        } else {
            "western region"
        };
        let sensor = if i == 1398 { 99 } else { i % 2 + 1 };
        let time = if i == 0 { hour } else { hour + HOUR + i };
        data.push_str(&format!(
            "{{\"time\":{time},\"area\":\"{area}\",\"sensor\":{sensor}}}\n"
        ));
    }
    let destination = || Destination {
        cache: "local".into(),
        service: "lab".into(),
        resource: "import".into(),
        resource_type: "observations".into(),
        file: "observations.rx".into(),
    };
    let token = node.upload(destination(), mapping, data.len() as u64)?;
    node.append(&token, 0, data.as_bytes())?;
    let result = node.import(&token)?;
    let profile = &result["statistics"];
    assert_eq!(profile["records"], 1401);
    assert_eq!(
        profile["state_trie"]["path"],
        serde_json::json!(["region", "sensor"])
    );
    assert_eq!(
        profile["state_trie"]["edges"],
        serde_json::json!({"\"eastern region\"":["1"],"\"western region\"":["2"],"\"rare\"":[]})
    );
    let branch = result["branch"].as_u64().unwrap() as u16;
    let rx = std::fs::read(root.join("definitions/observations.rx"))?;
    assert_eq!(node.register(&destination(), &rx)?, branch);
    drop(node);
    let node = Node::open(&root)?;
    let trie = node.trie();
    let registration = trie.definitions()?.resources().iter().find(|r| r.branch == branch).unwrap();
    assert_eq!(registration.binding["state_trie"], profile["state_trie"]);
    let file = std::fs::read(root.join(trie.route(branch)?.leaf_path()?))?;
    assert_eq!(
        trie.branches()
            .select([branch])
            .leaves()?
            .read(&file)?
            .len(),
        15
    );
    let leaves=trie.branches().select([branch]).leaves()?;
    assert_eq!(serde_json::to_value(leaves.history(&file)?)?,serde_json::json!([
        {"revision":1,"nodes":15,"added":15}
    ]));
    let children=|revision,parent| -> trunk_node::Result<serde_json::Value> {
        Ok(serde_json::to_value(leaves.children(&file,revision,parent,0)?)?)
    };
    let roots = children(1, 0)?;
    let roots = roots["nodes"].as_array().unwrap();
    assert_eq!(roots.len(), 3);
    for (root, expected) in roots.iter().zip(["eastern region", "rare", "western region"]) {
        assert_eq!(root["value"], expected);
        let id = u16::try_from(root["id"].as_u64().unwrap())?;
        let descendants = children(1, id)?;
        if expected == "rare" {
            assert_eq!(descendants["nodes"], serde_json::json!([]));
        } else {
            assert_eq!(descendants["nodes"][0]["field"], "sensor");
        }
    }
    assert!(leaves.children(&file, 1, u16::MAX, 0).is_err());
    assert!(leaves.children(&file, 2, 0, 0).is_err());
    let mut miss = node.query(
        branch,
        hour,
        hour + HOUR,
        Query::new().filter(Predicate::compare("region", Compare::Eq, "western region")),
    )?;
    assert_eq!(miss.fetch(10)?.len(), 0);
    assert_eq!(miss.scanned, 0);
    for (field, value, expected) in [("region", "rare", 1), ("region", "eastern region", 700)] {
        let mut cursor = node.query(
            branch,
            hour,
            hour + 2 * HOUR,
            Query::new().filter(Predicate::compare(field, Compare::Eq, value)),
        )?;
        let rows = cursor.fetch(2000)?.objects()?;
        assert_eq!(rows.len(), expected);
        assert!(
            rows.iter()
                .all(|r| r.contains(&(field.to_owned(), value.into())))
        );
    }
    let mut tail = node.query(
        branch,
        hour,
        hour + 2 * HOUR,
        Query::new().filter(Predicate::compare("sensor", Compare::Eq, 99u64)),
    )?;
    assert_eq!(tail.fetch(10)?.len(), 1);
    Ok(())
}

#[test]
fn mapped_enum_and_nullable_boolean_restore_from_measured_state() -> trunk_node::Result<()> {
    use data_seeds::{Compare, Predicate};
    use serde_json::json;
    let dir = tempfile::tempdir()?;
    let root = dir.path().join("node");
    let node = Node::install(&root, "State")?;
    let hour = 1_700_000_000_000 / HOUR * HOUR;
    let mapping: Mapping = serde_json::from_value(json!({
        "name":"entry","time_field":"t","time_format":"unix_ms",
        "fields":[{"name":"t","kind":"uint","size":6},
            {"name":"status","source":"s","kind":"tstr","size":1,"values":["\"ok\"","\"off\""]},
            {"name":"active","kind":"bool","size":1}]
    }))?;
    let mut records = String::new();
    for i in 0..1200 {
        let value = if i < 600 { "ok" } else { "off" };
        let active = match i {
            0 => "".into(),
            1 => ",\"active\":null".into(),
            _ => format!(",\"active\":{}", i < 600),
        };
        records.push_str(&format!(
            "{{\"t\":{},\"s\":\"{value}\"{active}}}\n",
            hour + i
        ));
    }
    let destination = Destination {
        cache: "local".into(),
        service: "lab".into(),
        resource: "import".into(),
        resource_type: "entry".into(),
        file: "entry.rx".into(),
    };
    let token = node.upload(destination, mapping, records.len() as u64)?;
    node.append(&token, 0, records.as_bytes())?;
    let result = node.import(&token)?;
    assert_eq!(
        result["statistics"]["state_trie"]["path"],
        json!(["status", "active"])
    );
    assert_eq!(result["statistics"]["fields"]["active"]["absent"], 1);
    assert_eq!(result["statistics"]["fields"]["active"]["null"], 1);
    assert_eq!(
        result["statistics"]["fields"]["status"]["distinct_lower_bound"],
        2
    );
    let branch = result["branch"].as_u64().unwrap() as u16;
    drop(node);
    let node = Node::open(&root)?;
    let mut rows = node.query(
        branch,
        hour,
        hour + HOUR,
        Query::new().filter(Predicate::compare("active", Compare::Eq, true)),
    )?;
    let page = rows.fetch(1200)?.objects()?;
    assert_eq!(page.len(), 598);
    assert!(
        page.iter()
            .all(|row| row.contains(&("status".into(), "ok".into())))
    );
    for (pred,expected) in [
        (Predicate::IsNull("active".into()),1),
        (Predicate::IsAbsent("active".into()),1),
        (Predicate::IsPresent("active".into()),1199),
    ] {
        let mut query=node.query(branch,hour,hour+HOUR,Query::new().filter(pred))?;
        assert_eq!(query.fetch(1400)?.len(),expected);
    }
    Ok(())
}

#[test]
fn numeric_arrays_survive_import_sealing_and_reopen() -> trunk_node::Result<()> {
    use serde_json::json;
    use trunk_node::DatasetMapping;

    let directory = tempfile::tempdir()?;
    let root = directory.path().join("node");
    let node = Node::install(&root, "Telemetry")?;
    let options: DatasetMapping = serde_json::from_value(json!({
        "time_field":"time","time_format":"unix_ms","format":{"embedded":{"calibration":"json","instrument":"toml","labels":"csv"}}
    }))?;
    let time = 1_700_000_000_000u64;
    let mut lines = String::new();
    for i in 0..12 {
        let readings = if i % 2 == 0 {
            json!([[1.25, -2.5], [0.0, 0.75]])
        } else {
            json!([[0.5, 3.0]])
        };
        lines.push_str(
            &json!({"time":time+i,"station":"north","readings":readings,
            "calibration":readings.to_string(),"serial":"00017",
            "instrument":"model = '007'\nactive = true","labels":"part,kind\n007,spare"})
            .to_string(),
        );
        lines.push('\n');
    }
    let token = node.upload(
        Destination {
            cache: "demo".into(),
            service: "plant".into(),
            resource: "sensors".into(),
            resource_type: "telemetry".into(),
            file: "telemetry.rx".into(),
        },
        options,
        lines.len() as u64,
    )?;
    node.append(&token, 0, lines.as_bytes())?;
    let result = node.import(&token)?;
    let branch = result["branch"].as_u64().unwrap() as u16;
    let bytes = std::fs::read(root.join("definitions/telemetry.rx"))?;
    let document = data_seeds::doc::read(bytes.as_slice())?;
    assert!(document.definitions().iter().any(|d| d.header.rx_name == "telemetry.instrument"));
    assert!(document.definitions().iter().any(|d| d.header.rx_name == "telemetry.labels"));
    drop(node);

    let node = Node::open(&root)?;
    let rows = node
        .query(branch, time, time + 12, Query::default())?
        .fetch(20)?
        .objects()?;
    assert_eq!(rows.len(), 12);
    for row in rows {
        let fields: std::collections::BTreeMap<_, _> = row.into_iter().collect();
        assert_eq!(fields["readings"], fields["calibration"]);
        assert_eq!(serde_json::to_value(&fields["instrument"])?,json!({"model":"007","active":true}));
        assert_eq!(serde_json::to_value(&fields["labels"])?,json!([{"part":"007","kind":"spare"}]));
        let i = u64::try_from(fields["time"].as_integer().unwrap()).unwrap() - time;
        let expected = if i % 2 == 0 {
            json!([[1.25, -2.5], [0, 0.75]])
        } else {
            json!([[0.5, 3]])
        };
        assert_eq!(serde_json::to_value(&fields["readings"])?, expected);
        assert_eq!(fields["serial"].as_text(), Some("00017"));
    }
    Ok(())
}

#[test]
fn sampled_object_arrays_keep_values_in_pods_history() -> trunk_node::Result<()> {
    use serde_json::json;
    use trunk_node::DatasetMapping;

    let directory = tempfile::tempdir()?;
    let root = directory.path().join("node");
    let node = Node::install(&root, "Astronomy")?;
    let options: DatasetMapping = serde_json::from_value(json!({
        "object_key":"id","timestamp_ms":"at","revision_field":"revision","format":{"embedded":{"trace":"json","detector":{"config":"yaml","serial":"xml"}}}
    }))?;
    let time = 1_700_000_000_000u64;
    let mut source = String::new();
    for id in 1..=12 {
        for rev in 1..=2 {
            let mut row = json!({"at":time+rev,"id":uuid::Uuid::from_u128(id).to_string(),"revision":rev,"mode":"exposure"});
            if rev == 1 {
                row["trace"] = json!("[[1.25,-0.5]]");
                row["detector"] = json!({"spectrum":[[-1.25,3.5],[0.75,0]],"config":"gain: [1, 4]","serial":"<code>007</code>"});
            }
            source.push_str(&row.to_string());
            source.push('\n');
        }
    }
    let token = node.upload(
        Destination {
            cache: "demo".into(),
            service: "sky".into(),
            resource: "detectors".into(),
            resource_type: "exposure".into(),
            file: "exposure.rx".into(),
        },
        options,
        source.len() as u64,
    )?;
    node.append(&token, 0, source.as_bytes())?;
    node.import(&token)?;
    drop(node);
    let node = Node::open(&root)?;
    let history = node.history(
        "demo/sky/detectors/exposure",
        &uuid::Uuid::from_u128(1).to_string(),
        0,
        1 << 48,
        false,
    )?;
    let rows = history["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(
        rows[0]["values"]["object"]["detector"]["spectrum"],
        json!([[-1.25, 3.5], [0.75, 0]])
    );
    assert_eq!(rows[0]["values"]["object"]["trace"], json!([[1.25,-0.5]]));
    assert_eq!(rows[0]["values"]["object"]["detector"]["config"],json!({"gain":[1,4]}));
    assert_eq!(rows[0]["values"]["object"]["detector"]["serial"],json!({"code":"007"}));
    assert!(rows[1]["values"]["object"].get("trace").is_none());
    assert!(rows[1]["values"]["object"].get("detector").is_none());
    Ok(())
}

#[test]
fn malformed_embedded_data_reports_the_late_record_before_registration() -> trunk_node::Result<()> {
    use serde_json::json;
    use trunk_node::DatasetMapping;
    let dir = tempfile::tempdir()?;
    let node = Node::install(&dir.path().join("node"), "Telemetry")?;
    let source = (1u64..=33)
        .map(|n| {
            let payload = if n == 33 {
                "ordinary prose"
            } else {
                "kind = 'sensor'"
            };
            json!({"time":1700000000000u64 + n,"station":"north","packet":payload}).to_string()
                + "\n"
        })
        .collect::<String>();
    let dest = Destination {
        cache: "demo".into(),
        service: "plant".into(),
        resource: "sensors".into(),
        resource_type: "event".into(),
        file: "event.rx".into(),
    };
    let mapping: DatasetMapping = serde_json::from_value(json!({
        "time_field":"time","time_format":"unix_ms","format":{"embedded":{"packet":"toml"}}
    }))?;
    let token = node.upload(dest, mapping, source.len() as u64)?;
    node.append(&token, 0, source.as_bytes())?;
    let error = node.import(&token).unwrap_err().to_string();
    assert!(error.contains("Record 33, field packet"), "{error}");
    assert!(node.trie().definitions()?.resources().is_empty());
    Ok(())
}
