// Real, sealed Beds, read through the same registered reader as Node::query.
use crate::{Node, Result};
use data_seeds::{
    Compare, Field, Predicate, Query, SeedDefinition, TIME_HOUR_MS as HOUR, doc,
};
use serde::Deserialize;
use serde_json::json;
use std::{collections::BTreeMap, fs, io::Write, path::Path};

#[derive(Deserialize)]
struct Event {
    time: u64,
    source_id: String,
    kind: String,
    #[serde(flatten)]
    fields: BTreeMap<String, serde_json::Value>,
}

fn replay(node: &Node, name: &str, category: &str, events: &[Event], _dir: &Path) -> Result<u16> {
    replay_with_options(node,name,category,events,json!({"time_field":"time","time_format":"unix_ms"}))
}

fn replay_with_options(node:&Node,name:&str,category:&str,events:&[Event],options:serde_json::Value) -> Result<u16> {
    let numeric = category == "status";
    let mut sample = Vec::new();
    for event in events {
        let mut row = json!({"time":event.time, "source_id":event.source_id});
        row[category] = if numeric { json!(event.kind.parse::<u16>()?) } else { json!(event.kind) };
        for (key, value) in &event.fields {
            row[key] = value.clone();
        }
        serde_json::to_writer(&mut sample, &row)?;
        sample.push(b'\n');
    }
    let mapping: crate::DatasetMapping = serde_json::from_value(options)?;
    let token = node.upload(crate::Destination {
        cache: "lab".into(), service: "public".into(), resource: name.into(), resource_type: name.into(),
        file: format!("{name}.rx")
    }, mapping, sample.len() as u64)?;
    let mut offset = 0;
    for chunk in sample.chunks(256 << 10) { offset = node.append(&token,offset,chunk)?; }
    let receipt = node.import(&token)?;
    assert_eq!(receipt["published_records"], events.len());
    Ok(u16::try_from(receipt["branch"].as_u64().ok_or("Missing branch")?)?)
}

#[path = "../tests/support/http.rs"]
mod transport;

#[test]
fn pack_origin_serves_only_persisted_addresses_after_restart() -> Result<()> {
    let scratch = tempfile::tempdir()?;
    let root = scratch.path().join("origin");
    let node = Node::install_with(&root, "Pack origin", crate::Storage::Pack)?;
    let hour = 1_620_000_000_000;
    let events: Vec<_> = [(7, "C"), (3, "A"), (3, "B")]
        .into_iter()
        .map(|(offset, id)| Event {
            time: hour + offset,
            source_id: id.into(),
            kind: "closed".into(),
            fields: BTreeMap::from([("repo".into(), json!(1)), ("issue".into(), json!(4))]),
        })
        .collect();
    let branch = replay(&node, "github", "state", &events, scratch.path())?;
    let route = node.trie().route(branch)?;
    let storage = route.event_storage()?;
    let prefix = root.join(storage.directory).join(storage.stem);
    let suffix = |ext| crate::ingress::suffix(&prefix, ext);
    let time = data_seeds::TimeTrie::open(std::sync::Arc::new(fs::read(suffix(".time"))?))?;
    let generation = crate::presentation::hex(&time.header().generation);
    let first = ((hour - time.header().origin) / HOUR) << 32 | 1;
    drop(node);
    assert!(!suffix(".beds").exists());
    fs::rename(suffix(".packs"), scratch.path().join("offline.packs"))?;
    let origin = crate::http::Origin::start(
        std::sync::Arc::new(Node::open(&root)?),
        "127.0.0.1:0".parse()?,
        "lab".into(),
        None,
    )?;
    let source = route.source()?;
    let lookup = |field: &str, value: &str| {
        transport::request(
            origin.addresses[0],
            "POST",
            &format!("/{source}/pointers"),
            &format!("Content-Type: application/json\r\nTrunk-Branch: {branch}\r\n"),
            &serde_json::to_vec(&json!({"from":hour,"to":hour+HOUR,"generation":generation,
                "hours":[hour],"fields":[field],"op":"equal","value":value}))
            .unwrap(),
        )
    };
    for (value, ordinal) in [("A", 0), ("B", 1), ("C", 2)] {
        let (status, wire) = lookup("source_id", value);
        assert!(status.starts_with("HTTP/1.1 200"), "{status} {wire:?}");
        assert_eq!(wire, (first + ordinal).to_le_bytes());
    }
    let (status, miss) = lookup("source_id", "no such ID");
    assert!(status.starts_with("HTTP/1.1 200") && miss.is_empty());
    // The sample covers this repeated field in the state trie.
    assert!(lookup("state", "closed").0.starts_with("HTTP/1.1 204"));
    fs::rename(
        suffix(&format!(".postings.{generation}")),
        scratch.path().join("offline.postings"),
    )?;
    assert!(lookup("source_id", "A").0.starts_with("HTTP/1.1 204"));
    Ok(())
}

fn psql(pg: &crate::postgres::Service, sql: &str) -> Result<Vec<String>> {
    use std::process::{Command, Stdio};
    let mut child = Command::new("psql")
        .args([
            "-XqAtw",
            "-v",
            "ON_ERROR_STOP=1",
            "-h",
            "127.0.0.1",
            "-p",
            &pg.address.port().to_string(),
            "-U",
            "trunk",
            "-d",
            "lab",
            "-f",
            "-",
        ])
        .env("PGPASSWORD", "fixture")
        .env("PGSSLMODE", "disable")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    child.stdin.take().unwrap().write_all(sql.as_bytes())?;
    let result = child.wait_with_output()?;
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    Ok(String::from_utf8(result.stdout)?
        .lines()
        .map(String::from)
        .collect())
}

#[test]
#[ignore = "exercises prepared PostgreSQL projections with psql 16 or newer"]
fn cli_and_pgwire_project_casts_across_minors() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().join("node");
    let node = Node::install_with(&root, "Cast projections", crate::Storage::Browse)?;
    let hour = 1_800_000_000_000;
    let mut branches = Vec::new();
    for minor in [2, 3] {
        let mut doc = doc::new("reading")
            .version(1, minor)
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
            .field(
                Field::new("reading")
                    .r#type("int")
                    .size(if minor == 2 { 2 } else { 4 }),
            )
            .field(Field::new("label").r#type("tstr"));
        let extra = if minor == 2 { "legacy_label" } else { "units" };
        doc = doc.field(Field::new(extra).r#type("tstr"));
        let rx = doc.sign()?;
        let branch = node.register_fresh(
            &crate::Destination {
                cache: "lab".into(),
                service: "public".into(),
                resource: "meters".into(),
                resource_type: "reading".into(),
                file: format!("reading-{minor}.rx"),
            },
            rx.bytes()?,
        )?;
        branches.push(branch);
        let def = SeedDefinition::prescribe(&rx)?;
        let id = [minor as u8; 10];
        let seed = def.ingest((), |_, s| {
            s.set_uint("time", hour + u64::from(minor))?
                .set_byte_string("id", &id)?
                .set_int("reading", if minor == 2 { -17 } else { 90000 })?
                .set_text_string("label", if minor == 2 { "42" } else { "unknown" })?;
            s.set_text_string(extra, if minor == 2 { "old" } else { "rpm" })?;
            Ok(())
        })?;
        seed.cap()?;
        node.ingest(branch, &seed.bytes()?, hour + 10)?;
    }
    node.commit(hour + 2 * HOUR)?;
    let node = std::sync::Arc::new(node);
    let socket = tmp.path().join("query.sock");
    let _control = crate::service::Service::start(node.clone(), &socket)?;
    let pg = crate::postgres::Service::start(
        node.clone(),
        "127.0.0.1:0",
        "fixture".into(),
        "",
        "",
        [("lab".into(), 0)].into(),
    )?;
    let query = r#"SELECT reading AS original, TRY_CAST(label AS SMALLINT) AS reading, CAST(reading AS BIGINT) AS wide, units FROM public."meters.reading" WHERE reading >= $1 ORDER BY original LIMIT 10"#;
    assert_eq!(
        psql(&pg, &format!("{query}\n\\bind -17\n\\g\n"))?,
        ["-17|42|-17|", "90000||90000|rpm"]
    );
    let sql = query.replace("$1", "'-17'");
    let args = [
        "beds",
        "query",
        "--socket",
        socket.to_str().unwrap(),
        "--scope",
        "lab/public",
        "--from",
        &hour.to_string(),
        "--to",
        &(hour + HOUR).to_string(),
        "--sql",
        &sql,
        "--json",
    ]
    .map(String::from);
    let mut output = Vec::new();
    crate::cli::run(&args, &[][..], &mut output, &mut Vec::new())?;
    let rows = std::str::from_utf8(&output)?
        .lines()
        .map(serde_json::from_str::<serde_json::Value>)
        .collect::<std::result::Result<Vec<_>, _>>()?;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["original"], -17);
    assert_eq!(rows[0]["reading"], 42);
    assert_eq!(rows[1]["original"], 90000);
    assert!(rows[1]["reading"].is_null());
    let wildcard =
        crate::sql::prepare(&node, &branches, r#"SELECT * FROM public."meters.reading""#)?;
    let selected = wildcard["plan"]["relational"]["selection"].as_array().unwrap();
    assert!(selected.iter().any(|s| s["field"] == "units"));
    assert!(!selected.iter().any(|s| s["field"] == "legacy_label"));
    let sql = r#"SELECT reading, CAST(reading AS SMALLINT) AS s, CAST(reading AS INTEGER) AS i, CAST(reading AS BIGINT) AS b, CAST(reading AS REAL) AS r, CAST(reading AS DOUBLE PRECISION) AS d, TRY_CAST(label AS BOOLEAN) AS flag FROM public."meters.reading""#;
    let desc = psql(&pg, &format!("{sql}\n\\gdesc\n"))?;
    assert_eq!(desc.len(), 7, "{desc:?}");
    for (actual, (name, types)) in desc.iter().zip([
        ("reading", &["int4", "integer"][..]),
        ("s", &["int2", "smallint"]),
        ("i", &["int4", "integer"]),
        ("b", &["int8", "bigint"]),
        ("r", &["float4", "real"]),
        ("d", &["float8", "double precision"]),
        ("flag", &["bool", "boolean"]),
    ]) {
        let (col, ty) = actual.split_once('|').unwrap();
        assert_eq!(col, name);
        assert!(types.contains(&ty), "{actual}");
    }
    Ok(())
}

#[test]
#[ignore = "exercises the SQL IDE wire protocol with psql 16 or newer"]
fn cli_and_pgwire_plan_the_same_event_query() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let from = 1_620_000_000_000;
    // A tiny resident hour intentionally uses a direct scan. Exercise both the
    // origin-pointer strategy and its local fallback with a larger resident hour.
    let resident_rows = 1024;
    let mut events = (0..resident_rows)
        .map(|i| Event {
            time: from + i,
            // Residual text includes many distinct values with the same initial and length.
            source_id: if i < 96 && i % 8 == 0 { "meter".into() } else { format!("m{i:04}") },
            kind: if i % 16 == 0 { "200" } else { "404" }.into(),
            fields: BTreeMap::from([("size".into(), json!(i))]),
        })
        .collect::<Vec<_>>();
    // Both client windows span the older hour. Its index is local and its PAC is absent.
    events.insert(0, Event {
        time: from - HOUR, source_id: "earlier".into(), kind: "404".into(),
        fields: BTreeMap::from([("size".into(), json!(500))]),
    });
    events.insert(0, Event {
        time: from - 2 * HOUR, source_id: "distant".into(), kind: "404".into(),
        fields: BTreeMap::from([("size".into(), json!(501))]),
    });
    let replica = remote_postings::Replica::new(tmp.path(), &events, from..from + HOUR)?;
    let node = replica.node.clone();
    let branch = replica.branch;
    // Historical import can also seal the remainder of the final summary day.
    let clock = fs::read(replica.pack_path.with_extension("time"))?;
    let live_time = data_seeds::TimeTrie::open(std::sync::Arc::new(clock))?.header().sealed + 5;
    let socket = tmp.path().join("query.sock");
    let _control = crate::service::Service::start(node.clone(), &socket)?;
    let pg = crate::postgres::Service::start(
        node.clone(),
        "127.0.0.1:0",
        "fixture".into(),
        "",
        "",
        [("lab".into(), 0)].into(),
    )?;
    let run = |sql: &str| psql(&pg, sql);
    let compare = |condition: &str, expected: &[u64]| -> Result<()> {
        let sql = format!(
            r#"SELECT size FROM public."nasa.nasa" WHERE {condition} ORDER BY size LIMIT 100"#
        );
        let mut output = Vec::new();
        let args = [
            "beds",
            "query",
            "--socket",
            socket.to_str().unwrap(),
            "--scope",
            "lab/public",
            "--from",
            &(from - 2 * HOUR).to_string(),
            "--to",
            &(live_time + 1).to_string(),
            "--sql",
            &sql,
            "--json",
            "--page-size",
            "2",
        ]
        .map(String::from);
        crate::cli::run(&args, &[][..], &mut output, &mut Vec::new())
            .map_err(|err| format!("CLI query {condition}: {err}"))?;
        let cli = std::str::from_utf8(&output)?
            .lines()
            .map(|l| {
                serde_json::from_str::<serde_json::Value>(l).unwrap()["size"]
                    .as_u64()
                    .unwrap()
            })
            .collect::<Vec<_>>();
        assert_eq!(cli, expected);
        assert_eq!(
            run(&format!("{sql};"))?,
            expected.iter().map(u64::to_string).collect::<Vec<_>>()
        );
        Ok(())
    };
    // This open-hour row must survive both a sealed index miss and a partial match.
    let def = node
        .trie()
        .registered()
        .definition(node.trie().route(branch)?.definition)?;
    let pill = def.ingest((), |_, s| {
        s.set_uint("time", live_time)?
            .set_byte_string("id", &[2; 10])?
            .set_text_string("source_id", "live")?
            .set_enum("status", 200u16.into())?
            .set_uint("size", 96)?;
        Ok(())
    })?;
    pill.cap()?;
    node.ingest(branch, &pill.bytes()?, live_time)?;
    compare(
        "status = 200 AND source_id = 'meter'",
        &[0, 16, 32, 48, 64, 80],
    )?;
    assert_eq!(
        run(
            "SELECT size FROM public.\"nasa.nasa\" WHERE status=200 AND source_id=$1 ORDER BY size LIMIT 3\n\\bind meter\n\\g\n"
        )?,
        ["0", "16", "32"]
    );
    compare("source_id = 'live'", &[96])?;
    compare("source_id = 'missing'", &[])?;
    compare(&format!("@time >= {from} AND (source_id = 'live' OR size = 5)"), &[5, 96])?;

    fs::rename(tmp.path().join("offline.packs"), &replica.pack_path)?;
    assert_eq!(run(r#"SELECT size FROM public."nasa.nasa" WHERE source_id = 'earlier'"#)?, ["500"]);
    compare("source_id = 'earlier'", &[500])?;
    compare("source_id = 'distant'", &[501])?;

    let check_scan = || -> Result<usize> {
        let mut cursor = node.query(
            branch,
            from,
            from + HOUR,
            Query::new()
                .filter(Predicate::compare("source_id", Compare::Eq, "m0001"))
                .select(["size"]),
        )?;
        assert_eq!(cursor.fetch(100)?.len(), 1);
        Ok(cursor.scanned)
    };
    assert_eq!(check_scan()?, 1);
    fs::rename(&replica.postings, tmp.path().join("offline"))
        .map_err(|err| format!("Taking the origin postings offline: {err}"))?;
    assert_eq!(check_scan()?, resident_rows as usize);
    compare(
        &format!("@time >= {from} AND status = 200 AND source_id = 'meter'"),
        &[0, 16, 32, 48, 64, 80],
    )?;
    Ok(())
}

mod remote_postings;

fn replay_status_events(node: &Node, start: u64, directory: &Path) -> Result<(u16, usize)> {
    let events: Vec<_> = (0..8)
        .map(|i| Event {
            time: start + i,
            source_id: format!("event-{i}"),
            kind: if i % 2 == 0 { "200" } else { "404" }.into(),
            fields: BTreeMap::new(),
        })
        .collect();
    let branch = replay(node, "alerts", "status", &events, directory)?;
    Ok((branch, events.len()))
}

#[test]
fn sealed_cursor_refreshes_after_metadata_replacement() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let node = Node::install(&tmp.path().join("node"), "Cursor refresh")?;
    let start = 1_620_000_000_000;
    let (branch, count) = replay_status_events(&node, start, tmp.path())?;
    let open = || {
        node.query(
            branch,
            start,
            start + HOUR,
            Query::new().select(["source_id"]),
        )
    };
    let route = node.trie().route(branch)?;
    let storage = route.event_storage()?;
    let time = node
        .root()
        .join(storage.directory)
        .join(format!("{}.time", storage.stem));
    // Different windows of one publication must keep independent row selections.
    let mut narrow = node.query(branch, start+1, start+3, Query::new().select(["source_id"]))?;
    assert_eq!(open()?.fetch(16)?.len(), count);
    assert_eq!(narrow.fetch(16)?.len(), 2);

    // A warm reader must also notice direct writes as well as atomic replacement.
    let policy = node.root().join("lab/lab.conf");
    let original = fs::read(&policy).ok();
    fs::write(&policy, b"version=1\n[policy.replication]\norigin=42\n")?;
    assert!(open().is_err());
    if let Some(original) = original { fs::write(&policy, original)?; } else { fs::remove_file(&policy)?; }
    assert_eq!(open()?.fetch(16)?.len(), count);
    for path in [node.root().join(route.leaf_path()?), time] {
        let mut pinned = open()?;
        let original = fs::read(&path)?;
        crate::ingress::atomic(&path, &vec![0xff; original.len()])?;
        assert!(open().is_err());
        assert_eq!(pinned.fetch(16)?.len(), count);
        crate::ingress::atomic(&path, &original)?;
        assert_eq!(open()?.fetch(16)?.len(), count);
    }
    Ok(())
}

#[test]
fn summary_queries_reuse_only_the_current_published_time() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let node = Node::install(&tmp.path().join("node"), "Time refresh")?;
    let start = 1_620_000_000_000;
    let (branch, expected) = replay_status_events(&node, start, tmp.path())?;
    let storage = node.trie().route(branch)?.event_storage()?;
    let relative = format!("{}/{}.time", storage.directory, storage.stem);
    let path = node.root().join(&relative);
    let pinned = node.published_time(&relative)?.unwrap();
    let next_hour = pinned.header().sealed;
    let count = || -> Result<u64> {
        Ok(node.timeline(&[branch], start, next_hour + HOUR)?["count"].as_u64().unwrap())
    };
    assert_eq!(count()?, expected as u64);
    assert!(std::sync::Arc::ptr_eq(&pinned, &node.published_time(&relative)?.unwrap()));

    // A different, valid publication can have exactly the same on-disk size.
    let first = pinned.leaf(start)?.unwrap();
    let tail = pinned.header().tail;
    let next = pinned.publish(next_hour + HOUR, Some(data_seeds::TimeLeaf {
        hour: next_hour, start: tail, end: tail + (first.end - first.start), ..first
    }))?;
    assert_eq!(next.bytes().len(), pinned.bytes().len());
    crate::ingress::atomic(&path, next.bytes())?;
    assert_eq!(count()?, 2 * expected as u64);
    assert!(pinned.leaf(next_hour)?.is_none());

    fs::write(&path, vec![0xff; pinned.bytes().len()])?;
    assert!(count().is_err());
    fs::remove_file(&path)?;
    assert!(node.published_time(&relative)?.is_none());
    std::os::unix::fs::symlink(tmp.path().join("outside.time"), &path)?;
    fs::write(tmp.path().join("outside.time"), pinned.bytes())?;
    assert!(node.published_time(&relative).is_err());
    fs::remove_file(&path)?;
    crate::ingress::atomic(&path, pinned.bytes())?;
    assert_eq!(count()?, expected as u64);
    Ok(())
}
