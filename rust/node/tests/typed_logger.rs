use ciborium::Value;
use data_seeds::seed::log::{self, QueryCheckpoint};
#[path = "support/log_socket.rs"]
mod log_socket;
use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use trunk_node::{Destination, Node, Storage, http::Origin};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

fn checkpoint() -> QueryCheckpoint {
    QueryCheckpoint {
        name: Some("read".into()),
        start: None,
        duration: Some(0.0),
    }
}

fn http_records(ms: u64) -> Result<Vec<Vec<u8>>> {
    let plan = log::http()?;
    let otel = log::http()?.opentelemetry()?;
    let ns = ms * 1_000_000;
    let mut batch = Vec::new();
    for (n, entropy) in [[1; 10], [2; 10]].iter().enumerate() {
        let mut a = plan.event_at(ns, entropy)?;
        a.time(ms)?
            .observed_time(ms)?
            .level(9)?
            .level_text("INFO")?
            .message("ready")?
            .trace_id([3; 16])?
            .span_id([4; 8])?
            .trace_flags(1)?
            .method("GET")?
            .route("/orders")?
            .status(201)?
            .duration(225)?
            .field("tenant", "north")?;
        let mut b = otel.event_at(ns, entropy)?;
        assert!(b.timestamp(ns + 1).is_err());
        assert!(b.field("http.response.status_code", 500).is_err());
        b.timestamp(ns)?
            .observed_timestamp(ns)?
            .severity_number(9)?
            .severity_text("INFO")?
            .body("ready")?
            .trace_id([3; 16])?
            .span_id([4; 8])?
            .trace_flags(1)?
            .http_request_method("GET")?
            .http_route("/orders")?
            .http_response_status_code(201)?
            .duration(225)?
            .field("tenant", "north")?;
        let (a, b) = (a.encode()?, b.encode()?);
        assert_eq!(a, b);
        batch.push(if n == 0 { a } else { b });
    }
    Ok(batch)
}

fn query_records(ms: u64) -> Result<Vec<Vec<u8>>> {
    let plan = log::query()?;
    let otel = log::query()?.opentelemetry()?;
    let ns = ms * 1_000_000;
    let mut batch = Vec::new();
    for (n, entropy) in [[5; 10], [6; 10]].iter().enumerate() {
        let mut a = plan.event_at(ns, entropy)?;
        a.time(ms)?
            .level(17)?
            .operation("execute")?
            .source("orders")?
            .query("SELECT * FROM events")?
            .status("error")?
            .error("timeout")?
            .user_agent("test")?
            .from(ms - 1)?
            .to(ms)?
            .rows(5)?
            .duration(1.25)?
            .checkpoints([checkpoint()])?
            .field("tenant", "north")?;
        let mut b = otel.event_at(ns, entropy)?;
        b.timestamp(ns)?
            .severity_number(17)?
            .operation("execute")?
            .source("orders")?
            .query("SELECT * FROM events")?
            .status("error")?
            .error("timeout")?
            .user_agent("test")?
            .from(ms - 1)?
            .to(ms)?
            .rows(5)?
            .duration(1.25)?
            .checkpoints([checkpoint()])?
            .field("tenant", "north")?;
        let (a, b) = (a.encode()?, b.encode()?);
        assert_eq!(a, b);
        batch.push(if n == 0 { a } else { b });
    }
    Ok(batch)
}

#[test]
fn typed_logs_round_trip_through_registered_roots_after_restart() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let dir = temp.path().join("db");
    let node = Arc::new(Node::install_with(&dir, "Logger Test", Storage::Pack)?);
    let origin = Origin::start(
        node.clone(),
        "127.0.0.1:0".parse()?,
        "local".into(),
        Some("test".into()),
    )?;
    let addr = origin.addresses[0];
    let ms = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as u64;
    let runtime = tokio::runtime::Runtime::new()?;
    let mut branches = Vec::new();
    for (kind, rx, records) in [
        (
            "http",
            log::http()?.definition().prescription().bytes().to_vec(),
            http_records(ms)?,
        ),
        (
            "query",
            log::query()?.definition().prescription().bytes().to_vec(),
            query_records(ms)?,
        ),
    ] {
        let branch = node.register_fresh(
            &Destination {
                cache: "local".into(),
                service: "test".into(),
                resource: "logs".into(),
                resource_type: kind.into(),
                file: format!("log.{kind}.rx"),
            },
            &rx,
        )?;
        branches.push((kind, branch));
        let definition = data_seeds::SeedDefinition::read(&rx)?;
        log_socket::post(
            &runtime,
            addr,
            &format!("local/test/logs/{kind}"),
            branch,
            &definition,
            records,
        )?;
    }
    drop(origin);
    drop(node);
    let reopened = Node::open(&dir)?;
    for (kind, branch) in branches {
        let rows = reopened
            .query(branch, ms, ms + 1, data_seeds::Query::new())?
            .fetch(10)?
            .objects()?;
        assert_eq!(rows.len(), 2);
        for row in rows {
            let get = |field| &row.iter().find(|(name, _)| name == field).unwrap().1;
            assert_eq!(
                get("attributes").as_array().unwrap()[0].as_map().unwrap(),
                &[("tenant".into(), "north".into())]
            );
            if kind == "http" {
                assert_eq!(get("status"), &Value::from(201));
                assert_eq!(get("method"), &Value::from("GET"));
                assert_eq!(get("observed_time"), &Value::from(ms));
                assert_eq!(get("trace_id"), &Value::Bytes(vec![3; 16]));
            } else {
                assert_eq!(get("status"), &Value::from("error"));
                assert_eq!(get("duration"), &Value::Float(1.25));
                let fields = get("checkpoints").as_array().unwrap()[0].as_map().unwrap();
                assert!(fields.contains(&("duration".into(), Value::Float(0.0))));
                assert!(!fields.iter().any(|(key, _)| key.as_text() == Some("start")));
            }
        }
    }
    Ok(())
}
