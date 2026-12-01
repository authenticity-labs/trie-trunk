use std::io::Cursor;

fn run(args: &[&str], input: &[u8]) -> Vec<u8> {
    let mut output = Vec::new();
    trunk_node::command::run(
        &args.iter().map(|s| s.to_string()).collect::<Vec<_>>(),
        Cursor::new(input),
        &mut output,
        &mut Vec::new(),
        false,
    )
    .unwrap();
    output
}

#[test]
fn stdin_format_inspection_and_doc_review_need_no_node() {
    let output = run(
        &["ports", "inspect", "-"],
        b"time,duration\n1700000000000,25\n",
    );
    let candidate: serde_json::Value = serde_json::from_slice(&output).unwrap();
    assert_eq!(candidate["profile"]["kind"], "delimited");
    assert_eq!(candidate["records"], 1);
    let mapping = br##"{"name":"sample","time_field":"time","time_format":"unix_ms","format":{"kind":"delimited"},"fields":[{"name":"time","kind":"uint","size":6},{"name":"duration","kind":"uint","size":1,"annotations":["@unit(ms)"]}]}"##;
    let reviewed = run(&["ports", "review", "-"], mapping);
    let review: serde_json::Value = serde_json::from_slice(&reviewed).unwrap();
    let fields = review["fields"].as_array().unwrap();
    let annotations = |name| &fields.iter().find(|f| f["name"] == name).unwrap()["annotations"];
    assert_eq!(annotations("time"), &serde_json::json!(["@time", "#summ(temporal)"]));
    assert_eq!(annotations("duration"), &serde_json::json!(["@unit(ms)", "#summ(numeric)"]));
    let rx = run(&["ports", "review", "-", "--rx"], mapping);
    let expected: data_seeds::ports::import::Mapping = serde_json::from_slice(mapping).unwrap();
    assert_eq!(rx, expected.prepare().unwrap().document.bytes().unwrap());
}

#[test]
fn sample_and_import_register_identical_models_only_import_publishes_rows() -> trunk_node::Result<()>
{
    use serde_json::{Value, json};
    use std::fs;
    use trunk_node::Node;
    let temp = tempfile::tempdir()?;
    let source = temp.path().join("input.json");
    let mapping = temp.path().join("mapping.json");
    let ts = 1_700_000_000_000_u64;
    for objects in [false, true] {
        let dataset:Vec<_>=(0..300).map(|i|json!({"seq":i,"at":ts+i,"area":if i==299 {"tail"}else{"north"},"skip":false,"nested":{"code":"ab"}})).collect();
        fs::write(&source, serde_json::to_vec(&dataset)?)?;
        let options = if objects {
            json!({"object_key":"seq","namespace":"test","timestamp_ms":"at"})
        } else {
            json!({"name":"rows","time_field":"at","time_format":"unix_ms","fields":[{"name":"at","kind":"uint","size":6},{"source":"area","name":"region","kind":"tstr","size":0},{"name":"skip","kind":"bool","size":0,"exclude":true},{"name":"seq","kind":"uint","size":2},{"name":"nested","kind":"any","size":0}]})
        };
        fs::write(&mapping, serde_json::to_vec(&options)?)?;
        let mut outcomes = Vec::new();
        for action in ["sample", "import"] {
            let root = temp.path().join(format!("{action}-{objects}"));
            drop(Node::install(&root, "workflow")?);
            let result: Value = serde_json::from_slice(&run(
                &[
                    "ports",
                    action,
                    source.to_str().unwrap(),
                    "--dir",
                    root.to_str().unwrap(),
                    "--scope",
                    "demo/lab/rows/rows",
                    "--mapping",
                    mapping.to_str().unwrap(),
                ],
                b"",
            ))?;
            assert_eq!(result["count"], 300);
            assert_eq!(
                result["published_records"],
                if action == "import" { 300 } else { 0 }
            );
            let stats = &result["statistics"];
            assert_eq!(stats["records"], 300);
            let field = if objects { "area" } else { "region" };
            assert_eq!(stats["fields"][field]["counts"]["\"tail\""], 1);
            let node = Node::open(&root)?;
            let branch = result["branch"].as_u64().unwrap() as u16;
            let trie = node.trie();
            let registry = trie.definitions()?;
            let entry = registry
                .resources()
                .iter()
                .find(|r| r.branch == branch)
                .unwrap();
            assert_eq!(entry.binding["state_trie"], stats["state_trie"]);
            assert!(
                stats["state_trie"]["edges"]
                    .as_object()
                    .is_some_and(|e| !e.is_empty())
            );
            let route = trie.route(branch)?;
            if objects {
                assert_eq!(
                    root.join(route.pods()?.unwrap()).exists(),
                    action == "import"
                );
            } else {
                let storage = route.event_storage()?;
                let prefix = root.join(storage.directory);
                assert_eq!(
                    prefix.join(format!("{}.time", storage.stem)).exists(),
                    action == "import"
                );
                if action == "import" {
                    assert_eq!(
                        node.query(branch, ts, ts + 300, data_seeds::Query::default())?
                            .fetch(300)?
                            .len(),
                        300
                    );
                }
                assert!(!stats["fields"].as_object().unwrap().contains_key("skip"));
            }
            outcomes.push((stats.clone(), fs::read(root.join("definitions/rows.rx"))?));
        }
        assert_eq!(outcomes[0], outcomes[1]);
    }
    Ok(())
}

#[test]
fn inferred_enums_accept_new_literals_after_sample_and_respect_scalar_rejection()
-> trunk_node::Result<()> {
    use pil_codec::authoring_language::language as lang;
    use serde_json::{Value, json};
    use std::fs;
    use trunk_node::Node;
    let temp = tempfile::tempdir()?;
    let root = temp.path().join("node");
    drop(Node::install(&root, "Enum review")?);
    let mapping = temp.path().join("mapping.json");
    fs::write(
        &mapping,
        serde_json::to_vec(
            &json!({"time_field":"at","time_format":"unix_ms","reject_enums":["label"],"annotations":{"status":["@otel(http.response.status_code)"]}}),
        )?,
    )?;
    let ts = 1_620_000_000_000;
    let rows: Vec<_> = (0..12)
        .map(|i| {
            let mut row = json!({"at":ts+i,"status":if i%2==0{200}else{404}});
            if i < 4 {
                row["label"] = json!("x");
            }
            row
        })
        .collect();
    let src = temp.path().join("rows.json");
    fs::write(&src, serde_json::to_vec(&rows)?)?;
    let result: Value = serde_json::from_slice(&run(
        &[
            "ports",
            "sample",
            src.to_str().unwrap(),
            "--scope",
            "test/log/http/event",
            "--dir",
            root.to_str().unwrap(),
            "--mapping",
            mapping.to_str().unwrap(),
        ],
        b"",
    ))?;
    let branch = result["branch"].as_u64().unwrap() as u16;
    let doc = data_seeds::doc::read(fs::read(root.join("definitions/event.rx"))?.as_slice())?;
    let fields = &doc.definitions()[0].fields;
    let status = fields.iter().find(|f| f.name == "status").unwrap();
    assert_eq!(status.base_kind(), [lang::ENUM, lang::UINT]);
    assert_eq!(status.size, 0);
    assert_eq!(status.values, vec![json!(200), json!(404)]);
    assert_eq!(
        fields
            .iter()
            .find(|f| f.name == "label")
            .unwrap()
            .base_kind(),
        [lang::TSTR, 0]
    );
    let node = Node::open(&root)?;
    let def = data_seeds::SeedDefinition::prescribe(&doc)?;
    let ordinal = def.prescription().field_ordinal("status").unwrap();
    assert_eq!(
        def.metadata(ordinal).unwrap().field,
        "http.response.status_code"
    );
    let hour = data_seeds::TIME_HOUR_MS;
    for (n, code) in [404, 418, 404, 429].into_iter().enumerate() {
        let mut pill = def.prescription().dispense();
        let mut id = [0; 10];
        id[0] = 0x70;
        id[2] = 0x80;
        id[9] = n as u8;
        let time = ts + (n / 2) as u64 * hour + (n % 2) as u64;
        pill.set_uint("at", time)?
            .set_byte_string("id", &id)?
            .set_enum("status", ciborium::Value::from(code as u64))?
            .cap()?;
        node.ingest(branch, &pill.bytes()?, time)?;
    }
    node.commit(ts + 3 * hour)?;
    drop(node);
    let node = Node::open(&root)?;
    let trie = node.trie();
    let file = fs::read(root.join(trie.route(branch)?.leaf_path()?))?;
    let leaves = trie.branches().select([branch]).leaves()?;
    let roots = serde_json::to_value(leaves.children(&file, 1, 0, 0)?)?;
    let edge = roots["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|edge| edge["field"] == "status" && edge["value"] == "404")
        .expect("sampled status 404 must have a trie edge");
    let id = u16::try_from(edge["leaf_id"].as_u64().unwrap())?;
    let storage = trie.route(branch)?.event_storage()?;
    let index = std::sync::Arc::new(fs::read(
        root.join(storage.directory)
            .join(format!("{}.indx", storage.stem)),
    )?);
    let fields = data_seeds::IndexFields::from_definition(&def)?;
    let size = index.len() / 2;
    for n in 0..2 {
        let rows = data_seeds::HourIndex::open(
            index.clone(),
            n * size..(n + 1) * size,
            ts + n as u64 * hour,
            fields,
        )?;
        assert_eq!(rows.time_leaf(0)?.1, id);
        assert_eq!(u64::from(rows.time_leaf(1)?.1), roots["leaf_id"].as_u64().unwrap());
    }
    for (code, count) in [(404u64, 2), (418, 1), (429, 1), (500, 0)] {
        let query =
            data_seeds::Query::new()
                .select(["status"])
                .filter(data_seeds::Predicate::compare(
                    "status",
                    data_seeds::Compare::Eq,
                    code,
                ));
        let rows = node.query(branch, ts, ts + 2 * hour, query)?.fetch(10)?;
        assert_eq!(
            rows.objects()?,
            vec![vec![("status".into(), ciborium::Value::from(code))]; count]
        );
    }
    Ok(())
}

#[path="support/http.rs"]
mod http;

#[test]
fn reviewed_source_matches_cli_and_http_draft_promotion_after_restart() -> trunk_node::Result<()> {
    use data_seeds::ports::design::Design;
    use serde_json::{Value, json};
    use std::{fs, sync::Arc};
    use trunk_node::{Node, http::Origin};

    fn design(request: Value) -> trunk_node::Result<Value> {
        Ok(serde_json::from_value::<Design>(request)?.run()?)
    }
    let temp = tempfile::tempdir()?;
    let timestamp = 1_700_000_000_000u64;
    for base in ["object", "event", "log"] {
        let data:Vec<_> = (0..100).map(|i| {
            let mut row=json!({"time":timestamp+i,"area":if i==99 {"west"} else {"east"},"kind":"reading","detail":{"class":"sensor"}});
            if base=="object" { row["id"]=format!("00000000-0000-4000-8000-{i:012x}").into(); }
            row
        }).collect();
        let source = serde_json::to_string(&data)?;
        let mut members = design(json!({"action":"sample","source":source}))?["members"].clone();
        let fields = members[0]["fields"].as_array_mut().unwrap();
        let mut columns = Vec::new();
        for field in fields {
            let original = field["name"].as_str().unwrap().to_owned();
            if original == "area" {
                field["name"] = "region".into();
            }
            if original == "kind" {
                assert_eq!(field["kind"], "enum");
                field["kind"] = "tstr".into();
                field["size"] = 0.into();
                field.as_object_mut().unwrap().remove("shape");
            }
            columns.push(json!({"source":original,"name":field["name"]}));
        }
        let built = design(json!({"action":"build","name":"reading","members":members}))?;
        let rx = design(
            json!({"action":"bind","base":base,"authored":true,"bytes":built,"id":"id","time":"time"}),
        )?;
        let reviewed = json!({"definition":rx,"fields":columns});
        let mapping = if base == "object" {
            json!({"reviewed":reviewed,"object_key":"id","id_field":"id","first_time_ms":timestamp,"records_per_hour":3600000})
        } else {
            reviewed
        };
        let src = temp.path().join("source.json");
        let map = temp.path().join("mapping.json");
        fs::write(&src, &source)?;
        fs::write(&map, serde_json::to_vec(&mapping)?)?;
        let mut outputs = Vec::new();
        for route in ["sample", "import", "draft"] {
            let root = temp.path().join(format!("{base}-{route}"));
            let node = Arc::new(Node::install(&root, "Reviewed onboarding")?);
            if route == "draft" {
                let headers = "Authorization: Bearer test\r\nResource-Service: lab\r\nResource-Name: readings\r\nResource-Type: reading\r\n";
                let origin = Origin::start(
                    node.clone(),
                    "127.0.0.1:0".parse()?,
                    "demo".into(),
                    Some("test".into()),
                )?;
                let (reply, error) = http::request(
                    origin.addresses[0],
                    "POST",
                    "/demo/definitions",
                    &format!("{headers}Draft-Action: sample\r\nContent-Type: application/json\r\n"),
                    &serde_json::to_vec(&json!({"source":source,"mapping":mapping}))?,
                );
                assert!(
                    reply.starts_with("HTTP/1.1 204"),
                    "{reply} {}",
                    String::from_utf8_lossy(&error)
                );
                let generation = reply
                    .lines()
                    .find_map(|l| l.strip_prefix("draft-generation: "))
                    .unwrap()
                    .to_owned();
                assert!(node.trie().definitions()?.resources().is_empty());
                drop(origin);
                drop(node);
                let node = Arc::new(Node::open(&root)?);
                let origin = Origin::start(
                    node.clone(),
                    "127.0.0.1:0".parse()?,
                    "demo".into(),
                    Some("test".into()),
                )?;
                let (reply, error) = http::request(
                    origin.addresses[0],
                    "POST",
                    "/demo/definitions",
                    &format!(
                        "{headers}Draft-Action: promote\r\nDraft-Generation: {generation}\r\nContent-Type: application/pil\r\n"
                    ),
                    &[],
                );
                assert!(
                    reply.starts_with("HTTP/1.1 204"),
                    "{reply} {}",
                    String::from_utf8_lossy(&error)
                );
            } else {
                drop(node);
                run(
                    &[
                        "ports",
                        route,
                        src.to_str().unwrap(),
                        "--dir",
                        root.to_str().unwrap(),
                        "--scope",
                        "demo/lab/readings/reading",
                        "--mapping",
                        map.to_str().unwrap(),
                    ],
                    b"",
                );
            }
            let node = Node::open(&root)?;
            let trie = node.trie();
            let binding = &trie.definitions()?.resources()[0].binding;
            assert_eq!(binding["onboarding_records"], 100);
            assert!(
                !binding["state_trie"]["edges"]
                    .as_object()
                    .unwrap()
                    .is_empty()
            );
            outputs.push((
                binding.clone(),
                fs::read(root.join("definitions/reading.rx"))?,
            ));
            if base == "object" && route == "draft" {
                // A replacement draft is assessed independently of the already published RX.
                let mut revised_members = members.clone();
                let revised_field = revised_members[0]["fields"]
                    .as_array_mut()
                    .unwrap()
                    .iter_mut()
                    .find(|f| f["name"] == "region")
                    .unwrap();
                revised_field["name"] = "district".into();
                let built =
                    design(json!({"action":"build","name":"reading","members":revised_members}))?;
                let revised = design(
                    json!({"action":"bind","base":base,"authored":true,"bytes":built,"id":"id","time":"time"}),
                )?;
                let mut mapping = mapping.clone();
                mapping["reviewed"]["definition"] = revised;
                let column = mapping["reviewed"]["fields"]
                    .as_array_mut()
                    .unwrap()
                    .iter_mut()
                    .find(|f| f["source"] == "area")
                    .unwrap();
                column["name"] = "district".into();
                let target = serde_json::from_value(
                    json!({"action":"sample","cache":"demo","service":"lab","resource":"readings","resource_type":"reading"}),
                )?;
                let draft = node.registration(
                    &target,
                    &serde_json::to_vec(&json!({"source":source,"mapping":mapping}))?,
                )?;
                assert!(draft.generation.is_some());
                assert_eq!(&node.trie().definitions()?.resources()[0].binding, binding);
            }
        }
        assert_eq!(outputs[0], outputs[1], "{base} import");
        assert_eq!(outputs[0], outputs[2], "{base} draft");
    }
    Ok(())
}

#[test]
fn resume_upload_after_restart_verifies_source_and_returns_the_same_receipt()
-> trunk_node::Result<()> {
    use serde_json::{Value, json};
    use trunk_node::{Destination, Node};
    let temp = tempfile::tempdir()?;
    let root = temp.path().join("node");
    let node = Node::install(&root, "Resume")?;
    let source = br#"[{"at":1700000000000,"active":true},{"at":1700000000001,"active":false},{"at":1700000000002,"active":true}]"#;
    let mapping: trunk_node::DatasetMapping =
        serde_json::from_value(json!({"time_field":"at","time_format":"unix_ms"}))?;
    let dest = Destination {
        cache: "demo".into(),
        service: "lab".into(),
        resource: "rows".into(),
        resource_type: "row".into(),
        file: "row.rx".into(),
    };
    let token = node.upload(dest, mapping, source.len() as u64)?;
    node.append(&token, 0, &source[..24])?;
    drop(node);
    let dir = root.to_str().unwrap();
    let status = || -> Value {
        serde_json::from_slice(&run(&["ports", "status", &token, "--dir", dir], b"")).unwrap()
    };
    assert_eq!(status()["received"], 24);
    let node = Node::open(&root)?;
    assert!(node.append(&token, 0, b"oops").is_err());
    assert_eq!(node.append(&token, 0, &source[..8])?, 24);
    assert_eq!(node.append(&token, 16, &source[16..32])?, 32);
    drop(node);
    let args = ["ports", "import", "-", "--resume", &token, "--dir", dir];
    let receipt: Value = serde_json::from_slice(&run(&args, source))?;
    assert_eq!(receipt["published_records"], 3);
    assert_eq!(receipt["pending_records"], 0);
    assert_eq!(status()["result"], receipt);
    assert_eq!(serde_json::from_slice::<Value>(&run(&args, b""))?, receipt);
    Ok(())
}
