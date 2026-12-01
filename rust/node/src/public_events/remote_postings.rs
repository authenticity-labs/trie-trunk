//! Two directories, one registered publication. Only the requested hours are
//! expanded into the replica's Beds using the production sparse writer.
use super::*;
use crate::{Storage, ingress::suffix};
use data_seeds::{TimeTrie, replication::ReceivedPack};
use std::{path::PathBuf, sync::Arc};

pub(super) struct Replica {
    pub node: Arc<Node>,
    pub branch: u16,
    pub postings: PathBuf,
    pub pack_path: PathBuf,
    _origin: crate::http::Origin,
}

impl Replica {
    pub fn new(dir: &Path, events: &[Event], resident: std::ops::Range<u64>) -> Result<Self> {
        let source = Node::install_with(&dir.join("origin"), "Origin", Storage::Pack)?;
        // Exercise residual text postings and BOX string replication on this field.
        let branch = replay_with_options(&source,"nasa","status",events,json!({
            "time_field":"time","time_format":"unix_ms","reject_enums":["source_id"],"variable_text":true
        }))?;
        let route = source.trie().route(branch)?;
        let storage = route.event_storage()?;
        let relative = Path::new(&storage.directory).join(&storage.stem);
        let prefix = source.root().join(&relative);
        let time = TimeTrie::open(Arc::new(fs::read(suffix(&prefix, ".time"))?))?;
        let generation = crate::presentation::hex(&time.header().generation);
        let postings = suffix(&prefix, &format!(".postings.{generation}"));

        let root = dir.join("replica");
        let source = Arc::new(source);
        let serve = |address| {
            crate::http::Origin::start(
                source.clone(),
                address,
                "lab".into(),
                Some("test-peer".into()),
            )
        };
        let origin = serve("127.0.0.1:0".parse()?)?;
        let address = origin.addresses[0];
        let url = format!("http://{address}");
        assert!(Node::bootstrap_beds(&root, "lab", &url, Some("wrong")).is_err());
        assert!(!root.exists());
        Node::bootstrap_beds(&root, "lab", &url, Some("test-peer"))?;
        let mut node = Node::open(&root)?;
        node.authorize_origin(&url, "test-peer")?;
        let local = fs::File::open(suffix(&root.join(relative), ".beds"))?;
        for leaf in time.range(time.header().first, time.header().sealed)? {
            let leaf = leaf?;
            if leaf.count > 0 {
                let mut byte = [1];
                std::os::unix::fs::FileExt::read_exact_at(&local, &mut byte, leaf.beds)?;
                assert_eq!(byte, [0], "bootstrap transferred a PAC");
            }
        }
        let mut first_query = node.query(
            branch,
            resident.start,
            resident.end,
            Query::new().select(["size"]),
        )?;
        while !first_query.fetch(4096)?.is_empty() {}
        drop(first_query);
        drop(node);
        drop(origin);
        fs::rename(suffix(&prefix, ".packs"), dir.join("offline.packs"))?;
        // Restart offline. The pinned registry, indexes and requested PACs survive.
        Node::bootstrap_beds(&root, "lab", &url, Some("test-peer"))?;
        let mut node = Node::open(&root)?;
        node.authorize_origin(&url, "test-peer")?;
        let node = Arc::new(node);
        let origin = serve(address)?;
        Ok(Self {
            node,
            branch,
            postings,
            pack_path: suffix(&prefix, ".packs"),
            _origin: origin,
        })
    }
}

#[test]
fn remote_addresses_skip_uncollected_hours() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let from = 1_620_000_000_000;
    let mut events = [
        (0, "outside"),
        (HOUR, "near"),
        (HOUR + 1, "near"),
        (HOUR + 2, "inside"),
        (2 * HOUR, "far"),
    ]
    .into_iter()
    .map(|(delta, id)| Event {
        time: from + delta,
        source_id: id.into(),
        kind: "200".into(),
        fields: BTreeMap::from([("size".into(), json!(delta))]),
    })
    .collect::<Vec<_>>();
    events.extend((1..=128).map(|i| Event {
        time: from + i,
        source_id: format!("observation-{i:04}"),
        kind: "200".into(),
        fields: BTreeMap::from([("size".into(), json!(i))]),
    }));
    events.sort_by_key(|e| e.time);
    let replica = Replica::new(tmp.path(), &events, from + HOUR..from + 2 * HOUR)?;
    let read = |start, end, text| -> Result<(usize, usize)> {
        let query = Query::new()
            .filter(Predicate::compare("source_id", Compare::Eq, text))
            .select(["size"]);
        let mut cursor = replica.node.query(replica.branch, start, end, query)?;
        Ok((cursor.fetch(100)?.len(), cursor.scanned))
    };
    assert_eq!(read(from, from + 2 * HOUR, "near")?, (2, 2));
    assert_eq!(read(from, from + 2 * HOUR, "missing")?, (0, 0));
    assert_eq!(read(from + HOUR + 1, from + HOUR + 2, "near")?, (1, 1));
    // The origin has postings but temporarily lacks its published PACs.
    assert!(read(from, from + HOUR, "outside").is_err());
    fs::rename(tmp.path().join("offline.packs"), &replica.pack_path)?;
    // Request a hole against a different sealed boundary. Even the scan
    // fallback must reject a PAC from the wrong snapshot.
    let route = replica.node.trie().route(replica.branch)?.event_storage()?;
    let local_time = suffix(
        &replica.node.root().join(route.directory).join(route.stem),
        ".time",
    );
    let time = TimeTrie::open(Arc::new(fs::read(&local_time)?))?;
    fs::write(
        &local_time,
        time.publish(time.header().sealed + HOUR, None)?.bytes(),
    )?;
    // The resident index rules out the missing initial without reading a PIL.
    assert_eq!(read(from + HOUR, from + 2 * HOUR, "missing")?, (0, 0));
    // "inner" shares the shape of "inside" and still requires one residual read.
    assert_eq!(read(from + HOUR, from + 2 * HOUR, "inner")?, (0, 1));
    let dest = local_time.with_extension("beds");
    let before = fs::read(&dest)?;
    let packed = fs::read(&replica.pack_path)?;
    let container = pil_codec::r#box::Box::open(&packed)?;
    let cold = container.get_at(time.leaf(from)?.unwrap().packs)?;
    assert!(pil_codec::pac_envelope::Control::read(cold[0])?.compressed);
    assert!(read(from, from + HOUR, "outside").is_err());
    assert_eq!(fs::read(&dest)?, before);
    fs::write(&local_time, time.bytes())?;
    // A crash after the first write can leave a nonzero prefix in the hole.
    let marker = suffix(
        &dest,
        &format!(
            ".{}.{from}.collecting",
            crate::presentation::hex(&time.header().generation)
        ),
    );
    fs::write(&marker, [])?;
    std::os::unix::fs::FileExt::write_all_at(
        &fs::OpenOptions::new().write(true).open(&dest)?,
        b"torn",
        time.leaf(from)?.unwrap().beds,
    )?;
    std::thread::scope(|s| -> Result<()> {
        let second = s.spawn(|| read(from, from + HOUR, "outside"));
        assert_eq!(read(from, from + HOUR, "outside")?, (1, 1));
        assert_eq!(second.join().unwrap()?, (1, 1));
        Ok(())
    })?;
    assert!(!marker.try_exists()?);
    let after = fs::read(&dest)?;
    let first = time.leaf(from)?.unwrap();
    let next = time.leaf(from + HOUR)?.unwrap();
    assert_ne!(
        &before[first.beds as usize..next.beds as usize],
        &after[first.beds as usize..next.beds as usize]
    );
    assert_eq!(&before[next.beds as usize..], &after[next.beds as usize..]);
    fs::rename(replica.postings, tmp.path().join("unavailable"))?;
    assert_eq!(read(from + HOUR, from + 2 * HOUR, "near")?, (2, 2));
    let branch = replica.branch;
    let root = replica.node.root().to_owned();
    drop(replica._origin);
    drop(replica.node);
    let reopened = Node::open(&root)?;
    let lookup = |hour, value: &str| -> Result<usize> {
        let mut c = reopened.query(
            branch,
            hour,
            hour + HOUR,
            Query::new()
                .filter(Predicate::compare("source_id", Compare::Eq, value))
                .select(["size"]),
        )?;
        Ok(c.fetch(100)?.len())
    };
    assert_eq!(lookup(from, "outside")?, 1);
    assert!(lookup(from + 2 * HOUR, "far").is_err());
    Ok(())
}

#[test]
fn sparse_box_strings_follow_the_selected_pac() -> Result<()> {
    dictionary_queries(false)
}

#[test]
#[ignore = "exercises the SQL IDE wire protocol with psql 16 or newer"]
fn cli_and_pgwire_read_sparse_box_strings() -> Result<()> {
    dictionary_queries(true)
}

fn dictionary_queries(with_clients: bool) -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let start = 1_620_000_000_000;
    let review = start + 30 * 24 * HOUR;
    // Half of the 256 recurring strings qualify for the monthly review. Later
    // hours use overlapping subsets so a replica can reuse individual ordinals.
    let labels: Vec<_> = (0..256)
        .map(|id| format!("observatory {id:03} / instrument {:0130x}", id * 431))
        .collect();
    let mut events = Vec::new();
    let mut random = 17u64;
    for (hour, count, choices, offset) in [
        (start, 2048, 256, 0),
        (start + HOUR, 2048, 256, 0),
        (review, 16384, 64, 0),
        (review + HOUR, 16384, 64, 32),
    ] {
        for i in 0..count {
            random = random.wrapping_mul(6364136223846793005).wrapping_add(1);
            let index = if hour < review {
                i % choices
            } else {
                (random >> 32) % choices
            };
            events.push(Event {
                time: hour + i,
                source_id: if hour == review && i == count - 1 {
                    "OBSERVATORY Inline-Only".into()
                } else if hour == review && i == count - 2 {
                    labels[42].to_uppercase()
                } else {
                    labels[(index + offset) as usize].clone()
                },
                kind: "200".into(),
                fields: BTreeMap::from([("size".into(), json!(i))]),
            });
        }
    }
    let replica = Replica::new(tmp.path(), &events, start..start + HOUR)?;
    fs::rename(tmp.path().join("offline.packs"), &replica.pack_path)?;
    let bytes = fs::read(&replica.pack_path)?;
    let origin = pil_codec::r#box::Box::open(&bytes)?;
    assert!(
        origin.has_common_strings(),
        "fixture did not promote any BOX entries"
    );
    let storage = replica.node.trie().route(replica.branch)?.event_storage()?;
    let prefix = replica
        .node
        .root()
        .join(storage.directory)
        .join(storage.stem);
    let time = TimeTrie::open(Arc::new(fs::read(suffix(&prefix, ".time"))?))?;
    let gen_id = crate::presentation::hex(&time.header().generation);
    let cache = suffix(&prefix, &format!(".beds.{gen_id}.strings"));
    let required = |hour| -> Result<std::collections::BTreeSet<usize>> {
        let leaf = time.leaf(hour)?.unwrap();
        let raw = origin.get_at(leaf.packs)?.to_vec();
        let n = raw.len();
        let pac =
            ReceivedPack::bounded(Arc::new(raw), 0..n, 32 << 20)?.plain_for_write(32 << 20)?;
        Ok(pil_codec::api::required_strings(pac.bytes())?
            .into_iter()
            .collect())
    };
    let first = required(review)?;
    let second = required(review + HOUR)?;
    assert_eq!(
        (
            first.len(),
            second.len(),
            first.intersection(&second).count()
        ),
        (64, 64, 32)
    );
    let stored = || -> Result<std::collections::BTreeSet<usize>> {
        let db = rusqlite::Connection::open(&cache)?;
        Ok(db
            .prepare("SELECT ordinal FROM strings")?
            .query_map([], |row| Ok(row.get::<_, u32>(0)? as usize))?
            .collect::<std::result::Result<_, _>>()?)
    };
    let branch = replica.branch;
    let query = |node: &Node, hour, label: &str| -> Result<()> {
        let mut cursor = node.query(
            branch,
            hour,
            hour + HOUR,
            Query::new()
                .filter(Predicate::compare("source_id", Compare::Eq, label))
                .select(["source_id"]),
        )?;
        let rows = cursor.fetch(1)?;
        assert_eq!(
            rows.objects()?,
            vec![vec![("source_id".to_owned(), label.to_owned().into())]]
        );
        Ok(())
    };
    assert!(!cache.try_exists()?);
    let label = origin.string(*first.first().unwrap()).unwrap();
    let next_label = origin.string(*second.first().unwrap()).unwrap();
    // Check the actual term dictionary and the wire response separately. A
    // partial index must never return an authoritative miss for a common term.
    let index = tantivy::Index::open_in_dir(replica.postings.join(review.to_string()))?;
    let coverage: serde_json::Value = serde_json::from_str(&index.load_metas()?.payload.unwrap())?;
    let field = index
        .schema()
        .get_field(coverage["fields"]["source_id"].as_str().unwrap())?;
    let searcher = index.reader()?.searcher();
    let frequency = |text: &str| searcher.doc_freq(&tantivy::Term::from_field_text(field, text));
    assert_eq!(frequency(label)?, 0);
    assert_eq!(frequency(&labels[42])?, 0, "the rare inline casing is covered by the BOX");
    assert!(origin.string_ordinal(&labels[42].to_uppercase()).is_none());
    assert_eq!(frequency("observatory inline-only")?, 1);
    let pointers = |op: &str, value: &str| {
        transport::request(
            replica._origin.addresses[0],
            "POST",
            "/lab/public/nasa/nasa/pointers",
            &format!(
                "Authorization: Bearer test-peer\r\nContent-Type: application/json\r\nTrunk-Branch: {branch}\r\n"
            ),
            &serde_json::to_vec(&json!({"from":review,"to":review+HOUR,"hours":[review],
                "generation":gen_id,"fields":["source_id"],"op":op,"value":value}))
            .unwrap(),
        )
    };
    assert!(
        pointers("contains", "oBsErVaToRy")
            .0
            .starts_with("HTTP/1.1 204")
    );
    assert!(pointers("equal", &label.to_uppercase()).0.starts_with("HTTP/1.1 204"));
    let (status, inline) = pointers("equal", "observatory inline-only");
    assert!(status.starts_with("HTTP/1.1 200"));
    assert_eq!(inline.len(), 8);

    if with_clients {
        let socket = tmp.path().join("query.sock");
        let _control = crate::service::Service::start(replica.node.clone(), &socket)?;
        let pg = crate::postgres::Service::start(
            replica.node.clone(),
            "127.0.0.1:0",
            "fixture".into(),
            "",
            "",
            [("lab".into(), 0)].into(),
        )?;
        let sql = |hour: u64, label: &str| {
            format!(
                r#"SELECT source_id FROM public."nasa.nasa" WHERE @time >= {hour} AND @time < {} AND source_id = '{label}' LIMIT 1"#,
                hour + HOUR
            )
        };
        let mut stdout = Vec::new();
        let args = [
            "beds",
            "query",
            "--socket",
            socket.to_str().unwrap(),
            "--scope",
            "lab/public",
            "--from",
            &review.to_string(),
            "--to",
            &(review + HOUR).to_string(),
            "--sql",
            &sql(review, label),
            "--json",
        ]
        .map(String::from);
        crate::cli::run(&args, &[][..], &mut stdout, &mut Vec::new())?;
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&stdout)?["source_id"],
            label
        );
        assert_eq!(stored()?, first);
        let rare = labels[42].to_uppercase();
        let sensitive = sql(review, &rare).replace("AND source_id =", r#"AND source_id COLLATE "C" ="#);
        assert_eq!(psql(&pg, &sensitive)?, [rare]);
        assert_eq!(psql(&pg, &sql(review + HOUR, next_label))?, [next_label]);
    } else {
        query(&replica.node, review, label)?;
        assert_eq!(stored()?, first);
        // With one corrupt cached string, the fresh half of this batch must
        // roll back too. Restore that entry and retry against the same origin.
        let common = *first.intersection(&second).next().unwrap();
        let replace = |value: &str| -> Result<()> {
            rusqlite::Connection::open(&cache)?.execute(
                "UPDATE strings SET value = ?1 WHERE ordinal = ?2",
                rusqlite::params![value, common as u32],
            )?;
            Ok(())
        };
        replace("different text")?;
        let error = query(&replica.node, review + HOUR, next_label).unwrap_err();
        assert!(
            error.to_string().contains("BOX string directory mismatch"),
            "{error}"
        );
        assert_eq!(stored()?, first);
        replace(origin.string(common).unwrap())?;
        query(&replica.node, review + HOUR, next_label)?;
    }
    assert_eq!(stored()?, first.union(&second).copied().collect());
    let mut mixed = replica.node.query(
        branch,
        review,
        review + HOUR,
        Query::new()
            .filter(Predicate::And(vec![
                Predicate::compare("status", Compare::Eq, 200),
                Predicate::Contains {
                    field: "source_id".into(),
                    text: "observatory".into(),
                },
            ]))
            .select(["source_id"]),
    )?;
    let mut count = 0;
    loop {
        let batch = mixed.fetch(1024)?;
        if batch.is_empty() {
            break;
        }
        count += batch.len();
    }
    assert_eq!(count, 16384);

    let root = replica.node.root().to_owned();
    drop(replica);
    let reopened = Node::open(&root)?;
    query(&reopened, review, label)?;
    Ok(())
}
