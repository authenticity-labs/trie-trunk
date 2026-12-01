use data_seeds::{TimeTrie, TIME_HOUR_MS};
use std::sync::Arc;

fn timeline() -> TimeTrie {
    // Reuse the existing ingestion fixture; do not fabricate event bytes.
    TimeTrie::open(Arc::new(include_bytes!(
        "../../../testdata/time-trie/server.time"
    ).to_vec())).unwrap()
}

#[test]
fn range_matches_existing_individual_hour_reads() {
    let trie = timeline();
    let header = trie.header();
    let from = header.first;
    let to = header.sealed;
    assert!(from < to);
    let mut range = trie.range(from, to).unwrap();
    let expected = ((to - from) / TIME_HOUR_MS) as usize;
    assert_eq!(range.size_hint(), (expected, Some(expected)));
    for hour in (from..to).step_by(TIME_HOUR_MS as usize) {
        assert_eq!(range.next().unwrap().unwrap(), trie.leaf(hour).unwrap().unwrap());
    }
    assert!(range.next().is_none());
    assert_eq!(range.size_hint(), (0, Some(0)));
}

#[test]
fn range_clips_to_publication_and_preserves_half_open_boundaries() {
    let trie = timeline();
    let from = trie.header().first;
    let to = trie.header().sealed;
    assert!(trie.range(from, from).is_err());
    assert!(trie.range(to, from).is_err());
    assert_eq!(trie.range(to, to + TIME_HOUR_MS).unwrap().count(), 0);
    assert_eq!(trie.range(from + 1, from + TIME_HOUR_MS).unwrap().count(), 1);
    assert_eq!(trie.range(from, to + TIME_HOUR_MS).unwrap().count(),
               trie.range(from, to).unwrap().count());
    if from >= TIME_HOUR_MS {
        assert_eq!(trie.range(from - TIME_HOUR_MS, from).unwrap().count(), 0);
    }
}

#[test]
fn occupied_hours_exclude_empty_edges_and_span_gaps() {
    use data_seeds::TimeLeaf;
    let hour = TIME_HOUR_MS;
    let mut trie = TimeTrie::create(0, [1; 16], 0).unwrap();
    trie = trie.publish(2 * hour, None).unwrap();
    assert_eq!(trie.occupied().unwrap(), None);
    for (at, start) in [(3, 0), (9, 2)] {
        let leaf = TimeLeaf {hour: at * hour, start, end: start + 2, count: 1, packs: 0, beds: 0};
        trie = trie.publish((at + 1) * hour, Some(leaf)).unwrap();
        assert_eq!(trie.occupied().unwrap(), Some(3 * hour..(at + 1) * hour));
    }
    trie = trie.publish(40 * hour, None).unwrap();
    assert_eq!(trie.occupied().unwrap(), Some(3 * hour..10 * hour));
}

#[test]
fn full_hour_uses_every_zero_based_ordinal() {
    use data_seeds::TimeLeaf;
    let time = TimeTrie::create(0, [0; 16], 0).unwrap();
    for shaped in [false, true] {
        for count in [(1u64 << 24) - 1, 1 << 24, (1 << 24) + 1] {
            let end = 1 + count + if shaped { count.div_ceil(3) } else { 0 };
            let leaf = TimeLeaf { hour: 0, start: 0, end, count, packs: 0, beds: 0 };
            let result = time.publish(TIME_HOUR_MS, Some(leaf));
            if count <= 1 << 24 {
                assert_eq!(result.unwrap().leaf(0).unwrap(), Some(leaf));
            } else {
                assert!(result.is_err());
            }
        }
    }
}
