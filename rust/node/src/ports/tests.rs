//! Stop the test node at actual persistence boundaries. Dropping an in-process
//! handle would run destructors and would miss several of these failure modes.
use super::*;
use data_seeds::TIME_HOUR_MS as HOUR;
use serde_json::{Value, json};

#[test]
fn import_crash_worker() -> Result<()> {
    let Some(root) = std::env::var_os("TRUNK_TEST_IMPORT_DIR") else {
        return Ok(());
    };
    let node = Node::open(std::path::Path::new(&root))?;
    let token = std::env::var("TRUNK_TEST_IMPORT_TOKEN")?;
    if std::env::var_os("TRUNK_TEST_SAMPLE").is_some() {
        node.sample(&token)?;
    } else {
        node.import(&token)?;
    }
    panic!("Import completed without hitting its interruption point");
}

enum Scenario {
    Events,
    Objects,
    Sample,
}
fn exercise(point: &str, scenario: Scenario) -> Result<()> {
    let objects = matches!(scenario, Scenario::Objects);
    let sample = matches!(scenario, Scenario::Sample);
    let temp = tempfile::tempdir()?;
    let root = temp.path().join("store");
    let node = Node::install(&root, "Recovery")?;
    let source = "test/lab/data/reading";
    let dest = Destination {
        cache: "test".into(),
        service: "lab".into(),
        resource: "data".into(),
        resource_type: "reading".into(),
        file: "reading.rx".into(),
    };
    let mapping: DatasetMapping = serde_json::from_value(if objects {
        json!({"object_key":"id","timestamp_ms":"at","revision_field":"rev"})
    } else {
        json!({"time_field":"at","time_format":"unix_ms"})
    })?;
    let id = "00220552-4585-4322-812c-9002f0aa5fa2";
    let current = crate::ingress::now() / HOUR * HOUR;
    let first = current - 6 * HOUR;
    let times = [first, first + HOUR, current];
    let rows: Vec<_> = times
        .iter()
        .enumerate()
        .map(|(i, t)| json!({"at":t, "id":id, "rev":i+1, "active":i%2==0}))
        .collect();
    let bytes = serde_json::to_vec(&rows)?;
    let token = node.upload(dest, mapping, bytes.len() as u64)?;
    node.append(&token, 0, &bytes)?;
    let original = fs::read(root.join("trunk.trie"))?;
    drop(node);
    let mut worker = std::process::Command::new(std::env::current_exe()?);
    if sample {
        worker.env("TRUNK_TEST_SAMPLE", "1");
    }
    let child = worker
        .args([
            "--exact",
            "ports::tests::import_crash_worker",
            "--nocapture",
        ])
        .env("TRUNK_TEST_IMPORT_CRASH", point)
        .env("TRUNK_TEST_IMPORT_DIR", &root)
        .env("TRUNK_TEST_IMPORT_TOKEN", &token)
        .output()?;
    assert_eq!(
        child.status.code(),
        Some(73),
        "{point}: {} {}",
        String::from_utf8_lossy(&child.stdout),
        String::from_utf8_lossy(&child.stderr)
    );
    if !matches!(point, "registry" | "receipt") {
        assert_eq!(
            fs::read(root.join("trunk.trie"))?,
            original,
            "{point} exposed a partial import"
        );
    }
    let mut before = None;
    for _ in 0..2 {
        let node = Node::open(&root)?;
        let result = if sample {
            node.sample(&token)?
        } else {
            node.import(&token)?
        };
        assert_eq!(result["sampled_records"], 3);
        assert_eq!(result["published_records"], if sample { 0 } else { 2 });
        assert_eq!(result["pending_records"], if sample { 0 } else { 1 });
        assert_eq!(node.progress(&token)?["result"], result);
        assert_eq!(
            node.trie()
                .route(result["branch"].as_u64().unwrap() as u16)?
                .source()?,
            source
        );
        assert!(
            !result["statistics"]["state_trie"]["edges"]
                .as_object()
                .unwrap()
                .is_empty()
        );
        let branch = result["branch"].as_u64().unwrap() as u16;
        let rows: Value = if sample {
            assert!(node.import(&token).is_err());
            assert!(!crate::ingress::has_retained_data(
                &root,
                &node.trie().route(branch)?
            )?);
            json!([])
        } else if objects {
            let history = node.history(source, id, 0, 1 << 48, false)?;
            let rows = history["rows"].clone();
            assert_eq!(rows.as_array().unwrap().len(), 2, "{history}");
            rows
        } else {
            let mut query =
                node.query(branch, first, current + HOUR, data_seeds::Query::default())?;
            let rows = query.fetch(10)?;
            assert_eq!(rows.len(), 3);
            serde_json::to_value(rows.objects()?)?
        };
        if let Some((previous, prior_rows)) = &before {
            assert_eq!(previous, &result);
            assert_eq!(prior_rows, &rows);
        }
        before = Some((result, rows));
        assert_eq!(fs::read_dir(job_path(&root, &token)?)?.count(), 1);
    }
    if objects {
        let node = Node::open(&root)?;
        node.commit(current + 3 * HOUR)?;
        assert_eq!(
            node.history(source, id, 0, 1 << 48, false)?["rows"]
                .as_array()
                .unwrap()
                .len(),
            3
        );
        assert_eq!(node.progress(&token)?["result"]["published_records"], 2);
    }
    Ok(())
}

#[test]
fn event_import_recovers_at_each_publication_boundary() -> Result<()> {
    for point in [
        "accepted", "hour", "prepared", "install", "registry", "receipt",
    ] {
        exercise(point, Scenario::Events)?;
    }
    Ok(())
}

#[test]
fn object_index_and_history_recover_after_interrupted_install() -> Result<()> {
    exercise("install", Scenario::Objects)
}

#[test]
fn accepted_sample_recovers_its_model_without_publishing_rows() -> Result<()> {
    exercise("prepared", Scenario::Sample)
}

#[test]
fn failed_receipt_write_can_finish_without_restarting_or_duplicate_publication() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let node = Node::install(&temp.path().join("node"), "Retry")?;
    let dest = Destination {
        cache: "lab".into(),
        service: "field".into(),
        resource: "readings".into(),
        resource_type: "event".into(),
        file: "event.rx".into(),
    };
    let mapping: DatasetMapping =
        serde_json::from_value(json!({"time_field":"at","time_format":"unix_ms"}))?;
    let ts = 1_700_000_000_000u64;
    let source = serde_json::to_vec(
        &json!([{"at":ts,"ok":true},{"at":ts+1,"ok":true},{"at":ts+2,"ok":false}]),
    )?;
    let token = node.upload(dest, mapping, source.len() as u64)?;
    node.append(&token, 0, &source)?;
    // The hourly files can be installed, but the receipt cannot be renamed into place.
    let obstruction = job_path(&node.root, &token)?.join("receipt.json.pending");
    fs::create_dir(&obstruction)?;
    assert!(node.import(&token).is_err());
    assert_eq!(node.progress(&token)?["retryable"], true);
    fs::remove_dir(obstruction)?;
    let receipt = node.import(&token)?;
    assert_eq!(node.progress(&token)?["result"], receipt);
    let branch = receipt["branch"].as_u64().unwrap() as u16;
    assert_eq!(
        node.query(branch, ts, ts + 3, data_seeds::Query::default())?
            .fetch(10)?
            .len(),
        3
    );
    assert_eq!(receipt["published_records"], 3);
    Ok(())
}

#[test]
fn import_uses_the_owner_memory_budget_and_can_retry_after_admission() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let node = Node::install(&temp.path().join("node"), "Budget")?;
    let mapping: DatasetMapping =
        serde_json::from_value(json!({"time_field":"at","time_format":"unix_ms"}))?;
    let dest = Destination {
        cache: "test".into(),
        service: "lab".into(),
        resource: "inputs".into(),
        resource_type: "event".into(),
        file: "event.rx".into(),
    };
    let bytes=br#"[{"at":1700000000000,"flag":true},{"at":1700000000001,"flag":true},{"at":1700000000002,"flag":false}]"#;
    let token = node.upload(dest, mapping, bytes.len() as u64)?;
    node.append(&token, 0, bytes)?;
    let budget = node.memory();
    let lease = budget.reserve(budget.limit() - budget.used())?;
    let error = node.import(&token).unwrap_err();
    assert!(error.to_string().contains("memory budget"), "{error}");
    assert_eq!(node.progress(&token)?["retryable"], true);
    assert!(node.trie().definitions()?.resources().is_empty());
    drop(lease);
    assert_eq!(node.import(&token)?["published_records"], 3);
    Ok(())
}

#[test]
fn reviewed_object_import_preserves_the_authored_minor_and_source_change_identity() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let node = Node::install(&temp.path().join("node"), "Identity")?;
    let id = "31313131-3131-3131-3131-313131313131";
    let time = 1795626000001u64;
    let change = uuid::Uuid::parse_str("01a213a6-5e81-7000-8000-000000000001")?;
    let rx = include_bytes!("../../../../testdata/object-revisions/meter-1.2.rx");
    let mut row = json!({"serial":id,"at":time,"reading":-17,"rev":1});
    let upload = |record: &Value| -> Result<String> {
        let mapping: DatasetMapping = serde_json::from_value(
            json!({"object_key":"serial","id_field":"serial",
            "event_id_field":"change","timestamp_ms":"at","revision_field":"rev",
            "reviewed":{"definition":rx.as_slice(),"fields":[{"name":"reading","source":"reading"}]}}),
        )?;
        let dest = Destination {
            cache: "demo".into(),
            service: "lab".into(),
            resource: "meters".into(),
            resource_type: "instrument".into(),
            file: "instrument.rx".into(),
        };
        let mut second = record.clone();
        second["at"] = (time + 1).into();
        second["rev"] = 2.into();
        second["change"] = "01a213a6-5e82-7000-8000-000000000002".into();
        let bytes = serde_json::to_vec(&[record, &second])?;
        let token = node.upload(dest, mapping, bytes.len() as u64)?;
        node.append(&token, 0, &bytes)?;
        Ok(token)
    };
    for invalid in [
        None,
        Some(Value::Null),
        Some(json!("01a213a6-5e82-7000-8000-000000000002")),
    ] {
        if let Some(value) = invalid {
            row["change"] = value;
        }
        assert!(node.import(&upload(&row)?).is_err());
        assert!(node.trie().definitions()?.resources().is_empty());
    }
    row["change"] = change.to_string().into();
    let receipt = node.import(&upload(&row)?)?;
    let branch = receipt["branch"].as_u64().unwrap() as u16;
    assert_eq!(node.trie().route(branch)?.minor, 2);
    let history = node.history("demo/lab/meters/instrument", id, 0, 1 << 48, false)?;
    let revision = history["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["revision"] == 1)
        .unwrap();
    assert_eq!(
        revision["values"]["event_id"]["$bytes"],
        json!(change.as_bytes())
    );
    Ok(())
}

#[test]
fn object_onboarding_measures_inherited_state_and_preserves_sparse_changes() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let node = Node::install(&temp.path().join("node"), "Sparse")?;
    let id = "31313131-3131-3131-3131-313131313131";
    let rows = json!([
        {"id":id,"rev":3,"at":1700000000003u64,"flag":false},
        {"id":id,"rev":1,"at":1700000000001u64,"flag":true,"label":"east"},
        {"id":id,"rev":2,"at":1700000000002u64,"label":null}
    ]);
    let source = serde_json::to_vec(&rows)?;
    let mapping: DatasetMapping = serde_json::from_value(
        json!({"object_key":"id","timestamp_ms":"at","revision_field":"rev"}),
    )?;
    let destination = Destination {
        cache: "demo".into(),
        service: "lab".into(),
        resource: "items".into(),
        resource_type: "item".into(),
        file: "item.rx".into(),
    };
    let token = node.upload(destination, mapping, source.len() as u64)?;
    node.append(&token, 0, &source)?;
    let receipt = node.import(&token)?;
    let stats = &receipt["statistics"]["fields"];
    assert_eq!(stats["flag"]["valued"], 3);
    assert_eq!(stats["label"]["null"], 2);
    let history = node.history("demo/lab/items/item", id, 0, 1 << 48, false)?;
    let changes = history["rows"].as_array().unwrap();
    assert!(changes[1]["values"]["object"].get("flag").is_none());
    assert_eq!(
        changes[1]["values"]["object"].get("label"),
        Some(&Value::Null)
    );
    assert!(changes[2]["values"]["object"].get("label").is_none());
    Ok(())
}
