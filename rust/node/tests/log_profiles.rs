//! A provider record enters through the public authenticated Roots socket. Inspect
//! the persisted PIL and the reader separately so restored fields cannot mask
//! a writer that never factored anything.
#[path = "support/log_socket.rs"]
mod log_socket;
use ciborium::Value;
use data_seeds::{
    Compare, Predicate, Query, SeedDefinition,
    seed::log::{Provider, ProviderPlan, Style},
};
use log_socket::Result;
use std::{
    fs,
    path::Path,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use trunk_node::{Destination, Node, Storage, http::Origin};

fn profile(kind: &str, field: &str, otel_key: &str, dd_key: &str) -> Result<()> {
    let filename = if kind == "log" {
        "log.rx".to_string()
    } else {
        format!("log.{kind}.rx")
    };
    let rx = fs::read(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../definitions")
            .join(&filename),
    )?;
    let def = SeedDefinition::read(&rx)?;
    let providers = if kind == "query" {
        None
    } else {
        Some((
            ProviderPlan::new(&def, Provider::OpenTelemetry)?,
            ProviderPlan::new(&def, Provider::Datadog)?,
        ))
    };
    let native = def.logger(Style::Trunk)?;
    let aliases = def.logger(Style::OpenTelemetry)?;
    let doc = data_seeds::doc::read(&rx)?;
    let width = |name: &str| {
        doc.definitions()[0]
            .fields
            .iter()
            .find(|f| f.name == name)
            .unwrap()
            .size
    };
    assert_eq!(
        (
            width("id"),
            width("time"),
            width("level"),
            width("duration"),
            width(field)
        ),
        (10, 6, 1, 8, 0)
    );
    if kind != "query" {
        assert_eq!((width("trace_id"), width("span_id")), (16, 8));
    }
    if kind == "db" {
        assert_eq!((width("port"), width("rows")), (2, 0));
    }
    let temp = tempfile::tempdir()?;
    let dir = temp.path().join("node");
    let node = Arc::new(Node::install_with(&dir, "DOC Logs", Storage::Pack)?);
    let resource_type = &doc.definitions()[0].header.rx_name;
    let mapping: trunk_node::DatasetMapping = serde_json::from_value(serde_json::json!({
        "definition":rx, "fields":[{"source":"time","name":"time"},{"source":field,"name":field}]
    }))?;
    let sample = (0..256).map(|i| serde_json::json!({
        "time":1_700_000_000_000u64 + i, (field): if i % 2 == 0 {"postgresql"} else {"clickhouse"}
    }).to_string()).collect::<Vec<_>>().join("\n");
    let token = node.upload(Destination {
        cache: "local".into(), service: "test".into(), resource: "logs".into(),
        resource_type: resource_type.clone(), file:filename.clone(),
    }, mapping, sample.len() as u64)?;
    node.append(&token, 0, sample.as_bytes())?;
    let branch = node.sample(&token)?["branch"].as_u64().unwrap() as u16;
    let origin = Origin::start(
        node.clone(),
        "127.0.0.1:0".parse()?,
        "local".into(),
        Some("test".into()),
    )?;
    const HOUR: u64 = 3_600_000;
    let ms = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as u64;
    let hour = ms / HOUR * HOUR;
    let mut records = Vec::new();
    for i in 0..256u16 {
        let term = if i % 2 == 0 {
            "postgresql"
        } else {
            "clickhouse"
        };
        let ns = ms * 1_000_000;
        let mut entropy = [0; 10];
        entropy[8..].copy_from_slice(&i.to_be_bytes());
        let vendor = Value::Text(format!("item-{i}"));
        let mut otel_attrs = vec![(otel_key.into(), term.into())];
        let mut dd_attrs = vec![
            (dd_key.into(), term.into()),
            ("timestamp".into(), ms.into()),
            ("vendor".into(), vendor.clone()),
        ];
        if kind == "workflow" || kind == "db" {
            let (key, dd_key, v) = if kind == "db" {
                (
                    "db.response.returned_rows",
                    "rows",
                    Value::from(u64::from(i)),
                )
            } else {
                (
                    "object",
                    "object",
                    match i % 3 {
                        0 => "meter".into(),
                        1 => u64::MAX.into(),
                        _ => Value::Bytes(vec![0, 255]),
                    },
                )
            };
            otel_attrs.push((key.into(), v.clone()));
            dd_attrs.push((dd_key.into(), v));
        }
        let a = Value::Map(vec![
            ("Timestamp".into(), ns.into()),
            ("Attributes".into(), Value::Map(otel_attrs)),
            ("vendor".into(), vendor.clone()),
        ]);
        let b = Value::Map(dd_attrs);
        let (a, b) = if let Some((otel, dd)) = &providers {
            (otel.encode(a, ns, &entropy)?, dd.encode(b, ns, &entropy)?)
        } else {
            let mut a = native.event(ns, &entropy)?;
            a.set(field, term)?;
            let mut b = aliases.event(ns, &entropy)?;
            b.set("Timestamp", ns)?.set(field, term)?;
            (a.encode()?, b.encode()?)
        };
        assert_eq!(a, b, "provider inputs resolve to identical PIL bytes");
        if i == 0 {
            use data_seeds::seed::log;
            macro_rules! typed {
                ($kind:ident, $setter:ident $(, $extra:ident ($value:expr))*) => {{
                    let logger = log::$kind()?.opentelemetry()?;
                    let mut event = logger.event_at(ns,&entropy)?;
                    event.timestamp(ns)?.$setter(term)?$(.$extra($value)?)*;
                    if kind != "query" {event.field("vendor",format!("item-{i}"))?;}
                    event.encode()?
                }};
            }
            let pil = match kind {
                "db" => typed!(database, db_system_name, db_response_returned_rows(0)),
                "query" => typed!(query, operation),
                "log" => typed!(generic, error_type),
                "http" => typed!(http, http_request_method),
                "messaging" => typed!(messaging, messaging_system),
                "security" => typed!(security, action),
                "job" => typed!(job, job),
                "task" => typed!(task, task),
                "workflow" => typed!(workflow, workflow, object("meter")),
                "system" => typed!(system, action),
                _ => unreachable!(),
            };
            assert_eq!(pil, a);
            records.push(pil);
        } else {
            records.push(if i % 2 == 0 { a } else { b });
        }
    }
    let pil_bytes: usize = records.iter().map(Vec::len).sum();
    log_socket::post(
        &tokio::runtime::Runtime::new()?,
        origin.addresses[0],
        &format!("local/test/logs/{resource_type}"),
        branch,
        &def,
        records,
    )?;
    drop(origin);
    drop(node);
    let node = Node::open(&dir)?;
    node.commit(hour + HOUR + 900_000)?;
    drop(node);
    let node = Node::open(&dir)?;
    let route = node.trie().route(branch)?;
    let paths = route.event_storage()?;
    let base = dir.join(paths.directory).join(paths.stem);
    let file = |suffix: &str| fs::read(format!("{}{suffix}", base.display()));
    let leaf = fs::read(dir.join(route.leaf_path()?))?;
    let trie = node.trie();
    let selection = || trie.branches().select([branch]);
    let leaves = selection().leaves()?;
    let roots = serde_json::to_value(leaves.children(&leaf, 1, 0, 0)?)?;
    let tree = leaves.read(&leaf)?;
    let categories = roots["nodes"].as_array().unwrap();
    assert_eq!(categories.len(), 2);
    assert!(categories.iter().all(|node| tree.is_terminal(node["leaf_id"].as_u64().unwrap() as u16)));
    let pack = file(".packs")?;
    let compressed_bytes = pack.len();
    let end = data_seeds::packs::footer_range(&pack, pack.len() as u64)?.start as usize;
    let time = data_seeds::TimeTrie::open(Arc::new(file(".time")?))?;
    let start = time.leaf(hour)?.unwrap().packs as usize;
    let mut raw = data_seeds::Packs::new();
    raw.pack(
        selection()
            .packs()?
            .open_pack(Arc::new(pack), start..end, 16 << 20)?,
    );
    let physical = raw.query(Query::new())?.fetch(300)?.objects()?;
    assert_eq!(physical.len(), 256);
    assert!(physical.iter().flatten().all(|(k, _)| k != field));
    if kind == "workflow" {
        for value in [
            Value::Text("meter".into()),
            u64::MAX.into(),
            Value::Bytes(vec![0, 255]),
        ] {
            assert!(
                physical
                    .iter()
                    .any(|row| row.contains(&("object".into(), value.clone())))
            );
        }
    }
    if kind == "db" {
        for (i, row) in physical.iter().enumerate() {
            assert!(row.contains(&("rows".into(), (i as u64).into())));
        }
    }
    for (term, expected) in [("postgresql", 128), ("missing", 0)] {
        let mut cursor = node.query(
            branch,
            hour,
            hour + HOUR,
            Query::new().filter(Predicate::compare(field, Compare::Eq, term)),
        )?;
        let rows = cursor.fetch(300)?.objects()?;
        assert_eq!(rows.len(), expected);
        assert!(
            rows.iter()
                .all(|r| r.contains(&(field.to_string(), term.into())))
        );
        assert_eq!(cursor.scanned, expected);
    }
    println!(
        "{kind}: RX {} B, 256 PILs {pil_bytes} B, .packs {compressed_bytes} B, .leaf {} B, .indx {} B; two leaves, 128/256 rows scanned for hit, 0/256 for miss",
        rx.len(),
        leaf.len(),
        file(".indx")?.len()
    );
    if kind == "db" {
        // Destroy only the temporary test PAC payload while retaining its footer.
        // A successful miss and failing hit distinguish index pruning from scanning
        // a cached PAC or filtering out the results after a decode.
        drop(node);
        let fresh = Node::open(&dir)?;
        let mut bytes = file(".packs")?;
        bytes[start..end].fill(0);
        fs::write(format!("{}.packs", base.display()), bytes)?;
        let search = |term: &str| {
            fresh.query(
                branch,
                hour,
                hour + HOUR,
                Query::new().filter(Predicate::compare(field, Compare::Eq, term)),
            )
        };
        assert!(
            search("missing")
                .expect("plan an indexed miss")
                .fetch(300)
                .expect("skip an excluded PAC")
                .is_empty()
        );
        assert!(
            search("postgresql")
                .and_then(|mut cursor| Ok(cursor.fetch(300)?))
                .is_err()
        );
    }
    Ok(())
}
#[test]
fn database() -> Result<()> {
    profile("db", "system", "db.system.name", "db.system")
}
#[test]
fn remaining_log_profiles() -> Result<()> {
    for (kind, field, otel, dd) in [
        ("query", "operation", "operation", "operation"),
        ("log", "error", "error.type", "error.kind"),
        ("http", "method", "http.request.method", "http.method"),
        ("messaging", "system", "messaging.system", "system"),
        ("security", "action", "action", "action"),
        ("job", "job", "job", "job"),
        ("task", "task", "task", "task"),
        ("workflow", "workflow", "workflow", "workflow"),
        ("system", "action", "action", "action"),
    ] {
        profile(kind, field, otel, dd)?;
    }
    Ok(())
}
