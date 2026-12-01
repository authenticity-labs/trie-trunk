use data_seeds::{Compare, Predicate, Query, TIME_HOUR_MS as HOUR, ports::import::Mapping};
use std::{fs, sync::Arc};
use trunk_node::{Destination, Node, Storage, http::Origin};

#[test]
fn idle_historical_events_close_the_last_day_and_resume_after_restart() -> trunk_node::Result<()> {
    let parent = tempfile::tempdir()?;
    let root = parent.path().join("origin");
    let node = Node::install_with(&root, "Test", Storage::Pack)?;
    let mapping: Mapping = serde_json::from_value(serde_json::json!({
        "name":"sample","time_field":"time","time_format":"unix_ms",
        "fields":[{"name":"time","kind":"uint","size":6},{"name":"value","kind":"uint","size":2}]
    }))?;
    let plan = mapping.prepare()?;
    let branch = node.register_fresh(&Destination {
        cache:"demo".into(),service:"lab".into(),resource:"readings".into(),
        resource_type:"sample".into(),file:"sample.rx".into(),
    }, plan.document.bytes()?)?;
    let day = 480_000 * HOUR;
    let append = |node: &Node, t: u64| -> trunk_node::Result<()> {
        let row = format!(r#"{{"time":{t},"value":7}}"#);
        let (_, pill) = plan.encode(row.as_bytes(), [7; 10])?;
        node.ingest(branch, &pill, t)?;
        Ok(())
    };
    append(&node, day + HOUR)?;
    assert_eq!(node.commit(day + 7 * 24 * HOUR)?, 1);
    let base = root.join("demo/lab/readings");
    let snapshot = || -> std::io::Result<_> {
        Ok((fs::read(base.join("sample.v1.time"))?, fs::read(base.join("sample.v1.summ"))?, fs::read(root.join("trunk.trie"))?))
    };
    let saved = snapshot()?;
    let time = data_seeds::TimeTrie::open(Arc::new(saved.0.clone()))?;
    assert_eq!(time.header().sealed, day + 24 * HOUR);
    drop(node);
    let node = Node::open(&root)?;
    assert_eq!(node.commit(day + 365 * 24 * HOUR)?, 0);
    assert_eq!(snapshot()?, saved);
    append(&node, day + 48 * HOUR)?;
    assert_eq!(node.commit(day + 50 * HOUR)?, 1);
    assert_eq!(node.time_bounds(&[branch])?, Some([day + HOUR, day + 49 * HOUR]));
    Ok(())
}

#[test]
fn sparse_replica_keeps_registered_summary_days_and_the_open_tail_offline() -> trunk_node::Result<()>
{
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().join("origin");
    let node = Arc::new(Node::install_with(&root, "Test", Storage::Pack)?);
    let mapping: Mapping = serde_json::from_value(serde_json::json!({
        "name":"reading","time_field":"time","time_format":"unix_ms",
        "fields":[{"name":"time","kind":"uint","size":6},{"name":"amount","kind":"float","size":8}]
    }))?;
    let plan = mapping.prepare()?;
    let branch = node.register_fresh(
        &Destination {
            cache: "demo".into(),
            service: "lab".into(),
            resource: "meters".into(),
            resource_type: "reading".into(),
            file: "reading.rx".into(),
        },
        plan.document.bytes()?,
    )?;
    let day = 480_000 * HOUR;
    for (i, hour) in [23, 25].into_iter().enumerate() {
        let t = day + hour * HOUR;
        let row = format!(r#"{{"time":{t},"amount":{i}.5}}"#);
        let (_, pill) = plan.encode(row.as_bytes(), [i as u8; 10])?;
        node.ingest(branch, &pill, t)?;
    }
    node.commit(day + 27 * HOUR)?;
    let storage = node.trie().route(branch)?.storage()?;
    let rel = std::path::Path::new(&storage.directory).join(format!("{}.summ", storage.stem));
    let origin = Origin::start(
        node.clone(),
        "127.0.0.1:0".parse()?,
        "demo".into(),
        Some("test".into()),
    )?;
    let url = format!("http://{}", origin.addresses[0]);
    let target = tmp.path().join("replica");
    let saved = tmp.path().join("withheld.summ");
    fs::rename(root.join(&rel), &saved)?;
    assert!(Node::bootstrap_beds(&target, "demo", &url, Some("test")).is_err());
    assert!(!target.exists());
    fs::rename(saved, root.join(&rel))?;
    Node::bootstrap_beds(&target, "demo", &url, Some("test"))?;
    assert_eq!(fs::read(root.join(&rel))?, fs::read(target.join(&rel))?);
    // An empty-hour commit advances the clock while the existing PAC and its address stay fixed.
    assert_eq!(node.commit(day + 29 * HOUR)?, 0);
    {
        let mut replica = Node::open(&target)?;
        replica.authorize_origin(&url, "test")?;
        let mut cursor = replica.query(
            branch, day + 25 * HOUR, day + 26 * HOUR, Query::new().select(["amount"]),
        )?;
        assert_eq!(cursor.fetch(10)?.len(), 1);
        drop(cursor);

        // Publishing another PAC changes the BOX. A missing PAC must still use the pinned layout.
        let t = day + 30 * HOUR;
        let (_, pill) = plan.encode(format!(r#"{{"time":{t},"amount":3.5}}"#).as_bytes(), [3; 10])?;
        node.ingest(branch, &pill, t)?;
        assert_eq!(node.commit(day + 32 * HOUR)?, 1);
        let mut stale = replica.query(branch, day, day + 24 * HOUR, Query::new())?;
        assert!(matches!(stale.fetch(10), Err(e) if e.to_string().contains("pinned publication")));
    }
    drop(origin);
    drop(node);
    let replica = Node::open(&target)?;
    let report = replica.summaries(
        &[branch],
        day,
        day + 27 * HOUR,
        HOUR,
        "amount",
        &Predicate::All,
    )?;
    assert_eq!(report["summary"]["count"], 2, "{report}");
    assert_eq!(report["missing"], serde_json::json!([]));
    let mut cursor = replica.query(
        branch,
        day,
        day + 24 * HOUR,
        Query::new().filter(Predicate::compare("amount", Compare::Ge, 100.0)),
    )?;
    assert!(cursor.fetch(100)?.is_empty());

    // Keep the footer and length intact while replacing the already cached
    // daily PAC. A stale pruning decision would still return an empty cursor.
    let path = target.join(&rel);
    let mut bytes = fs::read(&path)?;
    let span = data_seeds::summaries::SummaryBoxReader::open(&bytes)?.storage_range(0)?;
    bytes[span.start as usize..span.end as usize].fill(0);
    let replacement = target.join("replacement.summ");
    fs::write(&replacement, bytes)?;
    fs::rename(replacement, path)?;
    assert!(replica.query(branch, day, day + 24 * HOUR,
        Query::new().filter(Predicate::compare("amount", Compare::Ge, 101.0))).is_err());
    Ok(())
}
