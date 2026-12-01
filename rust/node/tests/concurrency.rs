use serde_json::{Value, json};
use std::{
    io::{ErrorKind, Read, Write},
    net::TcpStream,
    sync::Arc,
    time::Duration,
};
use trunk_node::{Node, http::Origin, postgres::Service};

#[path = "support/http.rs"]
mod transport;

#[test]
fn root_concurrency_policy_round_trips_and_limits_sql_sessions() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("node");
    let node = Arc::new(Node::install(&root, "Concurrency").unwrap());
    let api = Origin::start(
        node.clone(),
        "127.0.0.1:0".parse().unwrap(),
        "demo".into(),
        None,
    )
    .unwrap();
    let addr = api.addresses[0];
    let path = "/configurations?scope=%5B%5D";
    let snapshot = |path| {
        let (status, bytes) = transport::request(addr, "GET", path, "", &[]);
        assert!(status.starts_with("HTTP/1.1 200"), "{status}");
        serde_json::from_slice::<Value>(&bytes).unwrap()
    };
    let put = |path, rev: &Value, values: Value| {
        let body = json!({"category":"concurrency", "values":values});
        let headers = format!("Content-Type: application/json\r\nIf-Match: {rev}\r\n");
        transport::request(
            addr,
            "PUT",
            path,
            &headers,
            &serde_json::to_vec(&body).unwrap(),
        )
    };
    let before = snapshot(path);
    let key = "concurrency.postgres_connections";
    assert_eq!(before["local"][key], 32);
    assert_eq!(before["concurrencyLimits"][key]["fallback"], 32);
    let child = "/configurations?scope=%5B%22demo%22%5D";
    let (status, _) = put(child, &snapshot(child)["revision"], json!({key:1}));
    assert!(status.starts_with("HTTP/1.1 400"));
    for invalid in [json!(0), json!(1.5), json!(1025)] {
        assert!(
            put(path, &before["revision"], json!({key:invalid}))
                .0
                .starts_with("HTTP/1.1 400")
        );
    }
    assert!(
        put(path, &before["revision"], json!({key:1}))
            .0
            .starts_with("HTTP/1.1 200")
    );
    assert!(
        put(path, &before["revision"], json!({key:2}))
            .0
            .starts_with("HTTP/1.1 412")
    );
    let file: toml::Table = std::fs::read_to_string(root.join("trunk.conf")).unwrap().parse().unwrap();
    assert_eq!(file["version"].as_integer(), Some(1));
    assert_eq!(file["policy"]["concurrency"]["postgres_connections"].as_integer(), Some(1));
    let saved = snapshot(path);
    assert_eq!(saved["effective"][key], 1);
    drop(api);
    drop(node);

    let node = Arc::new(Node::open(&root).unwrap());
    let sql = Service::start(
        node,
        "127.0.0.1:0",
        "test".into(),
        "",
        "",
        Default::default(),
    )
    .unwrap();
    // SSLRequest elicits a one-byte response as soon as the listener admits the session.
    let connect = || {
        let mut connection = TcpStream::connect(sql.address).unwrap();
        connection.write_all(&[0, 0, 0, 8, 4, 210, 22, 47]).unwrap();
        connection
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        connection
    };
    let mut first = connect();
    let mut byte = [0];
    first.read_exact(&mut byte).unwrap();
    assert_eq!(byte, *b"N");
    let mut second = connect();
    second
        .set_read_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    assert!(matches!(
        second.read_exact(&mut byte).unwrap_err().kind(),
        ErrorKind::WouldBlock | ErrorKind::TimedOut
    ));
    drop(first);
    second
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    second.read_exact(&mut byte).unwrap();
    assert_eq!(byte, *b"N");
}
