#![cfg(feature = "registration")]
use data_seeds::{registration::Trunk, ports::{Candidate, Limits, uuid_time}};

fn sample(text: &str) -> Candidate {
    Candidate::read(text.as_bytes(), Limits::default()).unwrap()
}

#[test]
fn uuid_v7_precedes_timestamp_and_requires_correct_variant() {
    let id = "01890f47-3c00-7000-8000-000000000000";
    assert_eq!(uuid_time(id), Some(0x01890f473c00));
    for bad in [
        "01890f47-3c00-4000-8000-000000000000",
        "01890f47-3c00-7000-c000-000000000000",
        "01890f47-3c00-7000-0000-000000000000",
        "01890f47-3c00-7000-8000-00000000000z",
    ] {
        assert_eq!(uuid_time(bad), None);
    }
    let c = sample(&format!(
        "{{\"a_time\":\"2026-11-19T00:00:00Z\",\"id\":\"{id}\"}}\n"
    ));
    assert_eq!(c.time[0].kind, "uuidv7");
    assert_eq!(c.time[0].field, "id");
    assert_eq!(c.time[1].kind, "timestamp");
    assert!(c.complete);
}

#[test]
fn incomplete_uuid_coverage_is_visible_not_an_automatic_mapping() {
    let c = sample(
        "{\"id\":\"01890f47-3c00-7000-8000-000000000000\"}\n{\"id\":null}\n{}\n{\"id\":\"bad\"}\n",
    );
    assert_eq!(c.time[0].matched, 1);
    assert_eq!(c.time[0].missing_or_invalid, 3);
    let doc = c.document("candidate").unwrap();
    assert!(
        doc.definitions()[0]
            .fields
            .iter()
            .all(|f| f.annotations.is_empty())
    );
}

#[test]
fn widths_are_lossless_including_non_power_of_two_and_wide_json_integers() {
    let c = sample("{\"a\":65536,\"b\":-129,\"c\":340282366920938463463374607431768211455}\n");
    assert_eq!(
        c.fields
            .iter()
            .map(|f| (f.kind.as_str(), f.size))
            .collect::<Vec<_>>(),
        vec![("uint", 3), ("int", 2), ("uint", 16)]
    );
    c.document("candidate").unwrap().validate().unwrap();
    let c = sample("{\"n\":-128}\n{\"n\":127}\n");
    assert_eq!((c.fields[0].kind.as_str(), c.fields[0].size), ("int", 1));
    let c = sample("{\"n\":-170141183460469231731687303715884105728}\n");
    assert_eq!(c.fields[0].size, 16);
}

#[test]
fn conflicts_never_silently_cast_to_float_or_truncate() {
    for input in [
        "{\"n\":-1}\n{\"n\":340282366920938463463374607431768211455}\n",
        "{\"n\":9007199254740993}\n{\"n\":0.5}\n",
    ] {
        let c = sample(input);
        assert_eq!(c.fields[0].kind, "any");
        assert!(c.warnings.iter().any(|w| w.contains("review")));
    }
    assert!(
        Candidate::read(
            b"{\"n\":340282366920938463463374607431768211456}".as_slice(),
            Limits::default()
        )
        .is_err()
    );
}

#[test]
fn null_absent_and_nested_values_remain_distinct() {
    let c = sample("{\"n\":null,\"list\":[1,\"x\"],\"object\":{\"a\":1}}\n{\"n\":4}\n{}\n");
    let n = c.fields.iter().find(|f| f.name == "n").unwrap();
    assert_eq!((n.present, n.null, n.kind.as_str()), (2, 1, "uint"));
    let doc = c.document("candidate").unwrap();
    doc.validate().unwrap();
    assert_eq!(doc.definitions().len(), 1);
}

#[test]
fn limits_and_parse_failures_are_explicit() {
    let input = b"{\"a\":1}\n{\"a\":2}\n";
    for limits in [
        Limits { records: 1, ..Default::default() },
        Limits { bytes: 12, ..Default::default() },
    ] {
        assert!(Candidate::read(input.as_slice(), limits).is_err());
    }
    for invalid in [
        "{\"a\":1,\"a\":2}\n",
        "{\"a\":1}\nnot-json\n",
        "",
        "[1,2,3]\n",
    ] {
        assert!(
            Candidate::read(invalid.as_bytes(), Limits::default()).is_err(),
            "{invalid}"
        );
    }
    assert!(
        Candidate::read(
            input.as_slice(),
            Limits {
                record_bytes: 4,
                ..Default::default()
            }
        )
        .is_err()
    );
    assert!(
        Candidate::read(
            b"{\"a\":1,\"b\":2}".as_slice(),
            Limits {
                fields: 1,
                ..Default::default()
            }
        )
        .is_err()
    );
}

#[test]
fn text_without_time_requires_mapping_and_does_not_invent_annotations() {
    let c = sample("hello world\nsecond line\n");
    assert_eq!(c.format, "text");
    assert!(c.time.is_empty());
    assert!(
        c.warnings
            .iter()
            .any(|w| w.contains("Map an event timestamp"))
    );
    assert_eq!(c.fields[0].name, "message");
}

#[test]
fn candidate_belongs_to_trunk_ports_and_does_not_register() {
    let taxonomy = trie_trunk_taxonomy::Trunk::new("Local").unwrap();
    let bytes = taxonomy.bytes().to_vec();
    let trunk = Trunk::open(bytes.as_slice()).unwrap();
    let c = trunk
        .ports()
        .inspect(b"{\"message\":\"hello\"}".as_slice(), Limits::default())
        .unwrap();
    assert_eq!(c.records, 1);
    assert_eq!(taxonomy.bytes(), bytes);
}

#[test]
fn event_source_requires_time_but_not_an_id() {
    use data_seeds::ports::event::{Identity, Time};
    let candidate = sample("{\"observed\":\"2026-11-19T00:00:00Z\",\"value\":12}\n");
    let plan = candidate.event("observed").unwrap();
    assert_eq!(plan.time, Time::Timestamp("observed".into()));
    assert_eq!(plan.identity, Identity::Generate);
    assert!(candidate.event("value").is_err());
    assert!(sample("{\"value\":12}\n").event("time").is_err());
    assert!(sample("{\"time\":\"2026-11-19T00:00:00Z\"}\n{}\n").event("time").is_err());
}

#[test]
fn event_source_can_preserve_uuidv7_identity_and_time() {
    use data_seeds::ports::event::{Identity, Time};
    let candidate = sample("{\"key\":\"01890f47-3c00-7000-8000-000000000000\"}\n");
    let plan = candidate.event("key").unwrap();
    assert_eq!(plan.time, Time::UuidV7("key".into()));
    assert_eq!(plan.identity, Identity::Source("key".into()));
    assert!(sample("{\"key\":\"01890f47-3c00-4000-8000-000000000000\"}\n").event("key").is_err());
    assert!(sample("{\"key\":\"01890f47-3c00-7000-8000-000000000000\"}\n{\"key\":null}\n").event("key").is_err());
}

#[test]
fn ranges_preserve_actual_bounds_without_zero_padding() {
    for (input, min, max, kind, size) in [
        ("{\"n\":256}\n{\"n\":65536}\n", "256", "65536", "uint", 3),
        ("{\"n\":-129}\n{\"n\":-128}\n", "-129", "-128", "int", 2),
        ("{\"n\":-128}\n{\"n\":255}\n", "-128", "255", "int", 2),
        (
            "{\"n\":null}\n{\"n\":340282366920938463463374607431768211455}\n",
            "340282366920938463463374607431768211455",
            "340282366920938463463374607431768211455",
            "uint",
            16,
        ),
    ] {
        let c = sample(input);
        let f = &c.fields[0];
        let range = f.range.as_ref().unwrap();
        assert_eq!((range.min.as_str(), range.max.as_str()), (min, max));
        assert_eq!((f.kind.as_str(), f.size), (kind, size));
        c.document("ranges").unwrap().validate().unwrap();
    }
}

#[test]
fn float_width_requires_exact_roundtrip_not_only_small_magnitude() {
    for (values, width) in [
        ("1.5,2.25", 4),
        ("0.1,0.2", 8),
        ("1e40,2e40", 8),
        ("1e-50,2e-50", 8),
        ("-0.0,0.0", 4),
        ("16777217.0,1.0", 8),
    ] {
        let input = values
            .split(',')
            .map(|v| format!("{{\"n\":{v}}}\n"))
            .collect::<String>();
        let c = sample(&input);
        assert_eq!(
            (c.fields[0].kind.as_str(), c.fields[0].size),
            ("float", width),
            "{values}"
        );
        c.document("floats").unwrap().validate().unwrap();
    }
    let c = sample("{\"n\":1.5}\n{\"n\":2.25}\n");
    let range = c.fields[0].range.as_ref().unwrap();
    assert_eq!((range.min.as_str(), range.max.as_str()), ("1.5", "2.25"));
    assert!(Candidate::read(b"{\"n\":1e-999}".as_slice(), Limits::default()).is_err());
    assert!(Candidate::read(b"{\"n\":1e999}".as_slice(), Limits::default()).is_err());
}

#[test]
fn text_width_balances_utf8_padding_against_variable_offsets() {
    let c = sample("{\"s\":\"é\"}\n{\"s\":\"ab\"}\n");
    let f = &c.fields[0];
    assert_eq!(f.size, 2);
    let bytes = f.string_bytes.as_ref().unwrap();
    assert_eq!((bytes.min, bytes.max), (2, 2));
    c.document("text").unwrap().validate().unwrap();
    let c = sample("{\"s\":\"\"}\n{\"s\":\"🌱\"}\n{\"s\":null}\n");
    assert_eq!(c.fields[0].size, 0);
    let bytes = c.fields[0].string_bytes.as_ref().unwrap();
    assert_eq!((bytes.min, bytes.max), (0, 4));
}

#[test]
fn every_record_contributes_to_text_width_and_enum_cost() {
    let mut rows = String::new();
    for i in 0..291 * 5 {
        let payload = if i == 291 * 5 - 1 { "x".repeat(20000) } else { "ab".into() };
        let code = format!("{:07}", i % 291);
        let close = if i % 2 == 0 { "abc" } else { "abcd" };
        let row = serde_json::json!({"code":code,"id":format!("{i:07}"),"payload":payload,
                                     "close":close,"child":{"note":payload}});
        rows.push_str(&row.to_string());
        rows.push('\n');
    }
    let candidate = sample(&rows);
    let field = |name: &str| candidate.fields.iter().find(|f| f.name == name).unwrap();
    assert_eq!(field("code").size, 7);
    assert_eq!(field("code").enum_values.len(), 291);
    assert!(field("code").enum_values.iter().all(|v| v.count == 5));
    assert_eq!(field("id").size, 7);
    assert!(field("id").enum_values.is_empty());
    assert_eq!(field("close").size, 4);
    assert_eq!(field("payload").size, 0);
    assert_eq!(field("payload").string_bytes.as_ref().unwrap().max, 20000);
    assert_eq!(field("child").members[0].size, 0);
    candidate.document("shapes").unwrap().validate().unwrap();
}

#[test]
fn wider_ordinals_must_repay_the_dictionary_and_retained_counts_are_exact() {
    // Crossing 128 known ordinals would widen every one-byte numeric literal.
    let numeric: String = (0..129 * 4).map(|i| format!("{{\"n\":{}}}\n", i % 129)).collect();
    assert!(sample(&numeric).fields[0].enum_values.is_empty());

    // Retaining all these strings would exceed the inspector's evidence budget.
    // Reverse arrival order to check that late repetitions are counted equally.
    let source = |reverse| {
        let mut input = String::new();
        for i in 0..3000 * 8 {
            let k = if reverse { 2999 - i % 3000 } else { i % 3000 };
            input.push_str(&format!("{{\"category\":\"category-identifier-{k:04}\"}}\n"));
        }
        input
    };
    let choices = |text: String| sample(&text).fields[0].enum_values.iter()
        .map(|c| (c.value.clone(), c.count)).collect::<Vec<_>>();
    let forward = choices(source(false));
    assert!(!forward.is_empty());
    assert!(forward.iter().all(|(_, count)| *count == 8));
    assert_eq!(forward, choices(source(true)));
}

#[test]
fn bounded_enum_candidates_become_variable_enums_in_the_definition() {
    let c = sample(
        "{\"status\":200,\"method\":\"GET\"}\n{\"status\":200,\"method\":\"POST\"}\n{\"status\":404,\"method\":\"GET\"}\n{\"status\":200,\"method\":\"POST\"}\n{}\n{\"status\":null}\n",
    );
    let status = c.fields.iter().find(|f| f.name == "status").unwrap();
    assert_eq!(
        status
            .enum_values
            .iter()
            .map(|v| (v.value.as_str(), v.count))
            .collect::<Vec<_>>(),
        vec![("200", 3), ("404", 1)]
    );
    let method = c.fields.iter().find(|f| f.name == "method").unwrap();
    assert_eq!(
        method
            .enum_values
            .iter()
            .map(|v| (v.value.as_str(), v.count))
            .collect::<Vec<_>>(),
        vec![("\"GET\"", 2), ("\"POST\"", 2)]
    );
    let doc = c.document("categories").unwrap();
    for candidate in [status, method] {
        let field = doc.definitions()[0].fields.iter().find(|f| f.name == candidate.name).unwrap();
        assert_eq!(field.size, 0);
        let expected: Vec<serde_json::Value> = candidate.enum_values.iter()
            .map(|choice| serde_json::from_str(&choice.value).unwrap()).collect();
        assert_eq!(serde_json::to_value(&field.values).unwrap(), serde_json::json!(expected));
    }
    for input in [
        (0..100)
            .map(|i| format!("{{\"n\":{i}}}\n"))
            .collect::<String>(),
        "{\"id\":\"01890f47-3c00-7000-8000-000000000000\"}\n".repeat(4),
        "{\"at\":\"2026-11-19T00:00:00Z\"}\n".repeat(4),
        format!("{{\"text\":\"{}\"}}\n", "x".repeat(300)).repeat(4),
    ] {
        assert!(sample(&input).fields[0].enum_values.is_empty());
    }
}

#[test]
fn compatible_integer_and_float_samples_share_a_lossless_width() {
    for (input, width, min, max) in [
        ("{\"n\":1}\n{\"n\":2.5}\n", 4, "1", "2.5"),
        ("{\"n\":-3}\n{\"n\":2.5}\n", 4, "-3", "2.5"),
        ("{\"n\":16777217}\n{\"n\":2.5}\n", 8, "2.5", "16777217"),
        ("{\"n\":0}\n{\"n\":0.5}\n", 4, "0", "0.5"),
    ] {
        let c = sample(input);
        let f = &c.fields[0];
        assert_eq!((f.kind.as_str(), f.size), ("float", width));
        let r = f.range.as_ref().unwrap();
        assert_eq!((r.min.as_str(), r.max.as_str()), (min, max));
        c.document("numbers").unwrap().validate().unwrap();
    }
}

#[test]
fn inferred_widths_roundtrip_through_the_existing_seed_codec() {
    use ciborium::Value as Data;
    use data_seeds::{Cell, Packs, Query, SeedDefinition};
    let candidate = sample(
        "{\"n\":65536,\"ratio\":1.5,\"text\":\"🌱\"}\n{\"n\":256,\"ratio\":2.25,\"text\":\"a\\u0000\"}\n",
    );
    let definition = SeedDefinition::prescribe(&candidate.document("sized").unwrap()).unwrap();
    let mut pack = definition.fill(2).unwrap();
    let values = [(65536u32, 1.5, "🌱"), (256, 2.25, "a\0")];
    for &(n, ratio, text) in &values {
        let mut seed = definition.seed();
        seed.set_uint("n", n).unwrap();
        seed.set_float("ratio", ratio).unwrap();
        seed.set_text_string("text", text).unwrap();
        pack.load(seed).unwrap();
    }
    pack.seal().unwrap();
    let mut packs = Packs::new();
    packs.pack(definition.open(pack.into_bytes().unwrap()).unwrap());
    let batch = packs.query(Query::new()).unwrap().fetch(2).unwrap();
    let mut reader = batch.reader();
    for (i, (n, ratio, text)) in values.into_iter().enumerate() {
        let view = reader.view(i).unwrap();
        assert_eq!(view.get("n").unwrap(), Cell::Value(Data::from(n)));
        assert_eq!(view.get("ratio").unwrap(), Cell::Value(Data::Float(ratio)));
        assert_eq!(
            view.get("text").unwrap(),
            Cell::Value(Data::Text(text.into()))
        );
    }
}

#[test]
fn full_sample_counts_tail_only_fields_and_proposes_only_measured_edges() {
    let padding = "p".repeat(4000);
    let mut input = String::new();
    for i in 0..2200 {
        let label = if i < 1100 { format!("unique-{i}") } else { "recurring in the tail".into() };
        input.push_str(&format!("{{\"label\":\"{label}\",\"payload\":\"{padding}\"}}\n"));
    }
    input.push_str("{\"late\":65536,\"label\":null}\n{}\n");
    let c = sample(&input);
    assert!(c.complete);
    assert_eq!(c.records, 2202);
    assert_eq!(c.bytes as usize, input.len());
    assert!(c.preview.len() <= 12);
    assert_eq!(c.fields.iter().find(|f|f.name=="late").unwrap().size,3);
    let profile = c.statistics.unwrap();
    assert_eq!(profile.records, 2202);
    let label = &profile.fields["label"];
    assert_eq!((label.absent,label.null,label.valued),(1,1,2200));
    assert!(!label.distinct_exact);
    assert!(label.distinct_lower_bound >= 33);
    assert_eq!(profile.state_trie.path,["label"]);
    assert_eq!(profile.state_trie.edges.keys().collect::<Vec<_>>(),[&"\"recurring in the tail\"".to_string()]);
    input.push_str("{bad}\n");
    let invalid = Candidate::sample(input.as_bytes(), Limits::default(), None).unwrap();
    assert!(!invalid.failures.is_empty());
    assert!(invalid.statistics.is_none());
}

#[test]
fn equivalent_integer_spellings_share_one_edge_cost() {
    use data_seeds::ports::format::Event;
    use data_seeds::statistics::{Field, Statistics};
    let mut statistics = Statistics::default();
    // Each spelling alone is too infrequent to pay for an integer edge.
    for _ in 0..150 {
        for row in [br#"{"code":"007"}"#.as_slice(), br#"{"code":7}"#.as_slice()] {
            statistics.observe(&Event::json(row).unwrap()).unwrap();
        }
    }
    let profile = statistics.finish([Field {
        name: "code",
        kind: "uint",
        categorical: false,
    }]);
    assert_eq!(profile.state_trie.path, ["code"]);
    assert_eq!(profile.state_trie.edges.len(), 1);
    assert!(profile.state_trie.edges.contains_key("7"));
    assert_eq!(profile.placement_estimate.root_net_bytes, 43);
    assert_eq!(profile.placement_estimate.root_rows_lower_bound, 300);
    assert_eq!(profile.placement_estimate.child_net_bytes, 0);
}

#[test]
fn selected_enum_keeps_rare_observed_categories() {
    use data_seeds::ports::format::Event;
    use data_seeds::statistics::{Field, Statistics};
    let mut stats = Statistics::default();
    for _ in 0..600 {
        stats.observe(&Event::json(br#"{"code":"common"}"#).unwrap()).unwrap();
    }
    stats.observe(&Event::json(br#"{"code":"rare"}"#).unwrap()).unwrap();
    let profile = stats.finish([Field { name: "code", kind: "tstr", categorical: true }]);
    assert_eq!(profile.state_trie.path, ["code"]);
    assert_eq!(profile.state_trie.edges.len(), 2);
    assert!(profile.state_trie.edges.contains_key(r#""rare""#));
    assert_eq!(profile.placement_estimate.root_rows_lower_bound, 601);
    assert_eq!(profile.placement_estimate.root_net_bytes, 87);
}

#[test]
fn event_generator_writes_analytics_on_the_signed_root_definition() -> Result<(), data_seeds::Error> {
    use data_seeds::{Field, doc, ports::model::generated_summaries};
    let source = doc::new("reading")
        .field(Field::new("time").r#type("uint").size(6).annotation("@time"))
        .field(Field::new("latency").r#type("float").size(8))
        .field(Field::new("ok").r#type("bool"))
        .field(Field::new("status").closed_enum("tstr", ["open".into(), "closed".into()]))
        .field(Field::new("priority").closed_enum("uint", [1.into(), 2.into()]).annotation("#summ(ordinal)"))
        .field(Field::new("extension").enumeration("tstr", ["known".into()]).size(0))
        .field(Field::new("id").r#type("bytes").size(10).annotation("@event"));
    let signed = generated_summaries(source)?;
    let restored = doc::read(signed.bytes()?)?;
    let tags: Vec<_> = restored.definitions()[0].fields.iter()
        .map(|f| f.annotations.iter().find(|a| a.starts_with("#summ(")).map(String::as_str))
        .collect();
    assert_eq!(tags, [Some("#summ(temporal)"), Some("#summ(numeric)"), Some("#summ(boolean)"),
        Some("#summ(categorical)"), Some("#summ(ordinal)"), None, None]);
    assert_eq!(generated_summaries(restored)?.bytes()?, signed.bytes()?);
    Ok(())
}
