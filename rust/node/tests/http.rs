use data_seeds::{Field, SeedDefinition, doc};
use futures::{SinkExt, StreamExt};
use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};
use trunk_node::{Node, Storage, http::Origin};

#[path = "support/http.rs"]
mod transport;
use transport::request;

#[test]
fn registered_http_and_roots_acknowledge_only_durable_registered_data() {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().join("db");
    let node = Arc::new(Node::install_with(&root, "Test", Storage::Pack).unwrap());
    let origin = Origin::start(
        node.clone(),
        "127.0.0.1:0".parse().unwrap(),
        "local".into(),
        Some("test".into()),
    )
    .unwrap();
    let addr = origin.addresses[0];
    let auth = "Authorization: Bearer test\r\n";
    let (status, _) = request(addr, "GET", "/caches", "", &[]);
    assert!(status.starts_with("HTTP/1.1 401"));
    let doc = doc::new("sample")
        .field(
            Field::new("time")
                .r#type("uint")
                .size(6)
                .annotation("@time"),
        )
        .field(
            Field::new("id")
                .r#type("bytes")
                .size(10)
                .annotation("@event"),
        )
        .field(Field::new("value").r#type("uint").size(3))
        .sign()
        .unwrap();
    let placement = format!(
        "{auth}Definition-Fresh: true\r\nContent-Type: application/pil\r\nResource-Service: lab\r\nResource-Name: readings\r\nResource-Type: sample\r\n"
    );
    let (status, _) = request(
        addr,
        "POST",
        "/local/definitions",
        &placement,
        doc.bytes().unwrap(),
    );
    assert!(status.starts_with("HTTP/1.1 204"), "{status}");
    let field = |key: &str| {
        status
            .lines()
            .find_map(|line| {
                line.split_once(": ")
                    .filter(|(k, _)| k.eq_ignore_ascii_case(key))
                    .map(|(_, v)| v)
            })
            .unwrap()
    };
    let branch: u16 = field("trunk-branch").parse().unwrap();
    let (status, bytes) = request(addr, "GET", field("location"), auth, &[]);
    assert!(status.starts_with("HTTP/1.1 200"));
    assert!(
        node.trie()
            .definition_file("sample.rx")
            .unwrap()
            .matches(&bytes)
    );
    let published = doc::read(&bytes).unwrap();
    let (status, bytes) = request(addr, "GET", "/local/registries?kind=taxonomy", auth, &[]);
    assert!(status.starts_with("HTTP/1.1 200"));
    assert_eq!(bytes, node.trie().bytes());
    let (status, bytes) = request(addr, "GET", "/local/registries?kind=inventory", auth, &[]);
    assert!(status.starts_with("HTTP/1.1 200"), "{status}");
    assert!(!bytes.is_empty());
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let rx = SeedDefinition::prescribe(&published).unwrap();
    let seed = rx
        .ingest((), |_, s| {
            s.set_uint("time", now)?
                .set_byte_string("id", &[1; 10])?
                .set_uint("value", 42)?;
            Ok(())
        })
        .unwrap();
    seed.cap().unwrap();
    let bytes = seed.bytes().unwrap();
    let mut wire = (bytes.len() as u32).to_be_bytes().to_vec();
    wire.extend_from_slice(&bytes);
    let source = "/local/lab/readings/sample";
    let selector = format!("{auth}Trunk-Branch: {branch}\r\nContent-Type: application/pil\r\n");
    let (status, _) = request(
        addr,
        "POST",
        "/local/lab/other/sample/seeds",
        &selector,
        &bytes,
    );
    assert!(status.starts_with("HTTP/1.1 400"));
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        tokio::time::timeout(Duration::from_secs(10),async {
            let open=|path:&str,protocol:&str| {
                let mut req=format!("ws://{addr}{source}/{path}").into_client_request().unwrap();
                let h=req.headers_mut();
                h.insert("Authorization","Bearer test".parse().unwrap());
                h.insert("Trunk-Branch",branch.into());
                h.insert("Sec-WebSocket-Protocol",protocol.parse().unwrap());
                connect_async(req)
            };
            let (mut live,_)=open("roots","trunk.roots.v1").await.unwrap();
            let (mut tx,response)=open("seeds","trunk.seeds.v1").await.unwrap();
            assert_eq!(response.headers()["definition-version"],node.trie().route(branch).unwrap().digest);
            tx.send(Message::Binary(wire.clone().into())).await.unwrap();
            assert_eq!(tx.next().await.unwrap().unwrap().into_data().as_ref(), &[1]);
            assert_eq!(live.next().await.unwrap().unwrap().into_data().as_ref(),&wire);
            tx.send(Message::Binary(vec![0].into())).await.unwrap();
            assert!(matches!(tx.next().await.unwrap().unwrap(),Message::Close(Some(frame)) if u16::from(frame.code)==1007));
        }).await.unwrap();
    });
    drop(origin);
    drop(node);
    let reopened = Node::open(&root).unwrap();
    let rows = reopened
        .query(branch, now, now + 1, data_seeds::Query::default())
        .unwrap()
        .fetch(10)
        .unwrap();
    assert_eq!(rows.len(), 1);
    let hour = now / data_seeds::TIME_HOUR_MS * data_seeds::TIME_HOUR_MS;
    let end = hour + data_seeds::TIME_HOUR_MS;
    reopened.commit(end + 900_001).unwrap();
    let node = Arc::new(reopened);
    let origin = Origin::start(
        node.clone(),
        "127.0.0.1:0".parse().unwrap(),
        "local".into(),
        Some("test".into()),
    )
    .unwrap();
    let addr = origin.addresses[0];
    let (status, timeline) = request(
        addr,
        "GET",
        &format!("{source}/timelines?range={hour},{end}"),
        &selector,
        &[],
    );
    assert!(
        status.starts_with("HTTP/1.1 200"),
        "{status} {}",
        String::from_utf8_lossy(&timeline)
    );
    let generation = status
        .lines()
        .find_map(|l| l.strip_prefix("trunk-generation: "))
        .unwrap();
    let (status, packs) = request(
        addr,
        "GET",
        &format!("{source}/packs?range={hour},{end}"),
        &selector,
        &[],
    );
    assert!(
        status.starts_with("HTTP/1.1 200"),
        "{status} {}",
        String::from_utf8_lossy(&packs)
    );
    assert!(!packs.is_empty());
    let storage = node.trie().route(branch).unwrap().storage().unwrap();
    let file = root.join(storage.directory).join(storage.stem);
    assert!(
        std::fs::read(file.with_added_extension("packs"))
            .unwrap()
            .starts_with(&packs)
    );
    let index = std::fs::read(file.with_added_extension("indx")).unwrap();
    let end_row = index.len() / data_seeds::HourIndex::ROW_BYTES;
    let (status, bytes) = request(
        addr,
        "GET",
        &format!("{source}/indexes?generation={generation}&rows=0,{end_row}"),
        &selector,
        &[],
    );
    assert!(
        status.starts_with("HTTP/1.1 200"),
        "{status} {}",
        String::from_utf8_lossy(&bytes)
    );
    assert_eq!(bytes, index);
}

#[test]
fn native_and_client_residual_searches_share_one_origin_score() {
    let temporary = tempfile::tempdir().unwrap();
    let node = Arc::new(Node::install_with(&temporary.path().join("db"), "Test", Storage::Pack).unwrap());
    let doc = doc::new("message")
        .field(Field::new("time").r#type("uint").size(6).annotation("@time"))
        .field(Field::new("id").r#type("bytes").size(10).annotation("@event"))
        .field(Field::new("text").r#type("tstr")).sign().unwrap();
    let branch = node.register_fresh(&trunk_node::Destination {
        cache:"local".into(), service:"test".into(), resource:"messages".into(),
        resource_type:"message".into(), file:"message.rx".into(),
    }, doc.bytes().unwrap()).unwrap();
    let definition = SeedDefinition::prescribe(&doc).unwrap();
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
    for block in 0..16 {
        let mut wire = Vec::new();
        for offset in 0..256 {
            let ordinal: u32 = block * 256 + offset;
            let mut id = [0; 10];
            id[6..].copy_from_slice(&ordinal.to_be_bytes());
            let value = format!("record-{ordinal}");
            let seed = definition.ingest((), |_, s| {
                s.set_uint("time", now)?.set_byte_string("id", &id)?.set_text_string("text", &value)?;
                Ok(())
            }).unwrap();
            seed.cap().unwrap();
            let bytes = seed.bytes().unwrap();
            wire.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
            wire.extend_from_slice(&bytes);
        }
        node.ingest_batch(branch, &wire, now).unwrap();
    }
    let mut query = node.query(branch, now, now + 1, data_seeds::Query::new().filter(
        data_seeds::Predicate::compare("text", data_seeds::Compare::Eq, "Missing")
    )).unwrap();
    assert!(query.fetch(1).unwrap().is_empty());
    let origin = Origin::start(node, "127.0.0.1:0".parse().unwrap(), "local".into(), Some("test".into())).unwrap();
    let addr = origin.addresses[0];
    let auth = "Authorization: Bearer test\r\nContent-Type: application/json\r\n";
    let ranked = || {
        let (status, bytes) = request(addr, "GET", "/search-terms", auth, &[]);
        assert!(status.starts_with("HTTP/1.1 200"));
        serde_json::from_slice::<serde_json::Value>(&bytes).unwrap()
    };
    let fingerprint = "2e941ad2515f4fbf"; // XXH3-64 of the folded query term.
    assert_eq!(ranked(), serde_json::json!([{"fingerprint":fingerprint,"score":1}]));
    let report = serde_json::json!({"branches":[branch],"terms":[fingerprint,fingerprint]});
    let (status, _) = request(addr, "POST", "/search-terms", auth, report.to_string().as_bytes());
    assert!(status.starts_with("HTTP/1.1 204"));
    assert_eq!(ranked(), serde_json::json!([{"fingerprint":fingerprint,"score":2}]));
    let raw = serde_json::json!({"branches":[branch],"terms":["Missing"]});
    let (status, _) = request(addr, "POST", "/search-terms", auth, raw.to_string().as_bytes());
    assert!(status.starts_with("HTTP/1.1 400"));
}
