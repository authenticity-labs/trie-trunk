use data_seeds::ports::{
    Limits, Ports,
    format::{Cell, Profile},
    import::{Column, Mapping},
};
fn profile(kind: &str) -> Profile {
    Profile {
        kind: kind.into(),
        ..Default::default()
    }
}
fn sample(text: &str, p: Profile) -> data_seeds::ports::Candidate {
    Ports
        .sample_with(
            text.as_bytes(),
            Limits::default(),
            Some(text.len() as u64),
            Some(p),
        )
        .unwrap()
}
#[test]
fn xml_detection_prefers_event_structure_over_repeated_leaf_elements() {
    let text = b"<events><event at=\"2026-01-01T00:00:00Z\"><duration>25</duration><tag>a</tag><tag>b</tag></event></events>";
    let candidate = Ports
        .sample(text.as_slice(), Limits::default(), None)
        .unwrap();
    assert_eq!(candidate.profile.record, "/events/event");
    assert_eq!(candidate.records, 1);
    assert!(candidate.failures.is_empty());
    assert_eq!(candidate.preview[0].fields["tag"], "[a, b]");
}
#[test]
fn quoted_csv_is_not_split_on_lines_and_preserves_exact_values() {
    let text = "time,amount,note,status\r\n1700000000000,340282366920938463463374607431768211455,\"a,b\r\n\"\"quoted\"\"\",200\r\n";
    let p = profile("delimited");
    let s = sample(text, p.clone());
    assert!(s.failures.is_empty(), "{:?}", s.failures);
    assert_eq!(s.records, 1);
    assert_eq!(
        s.fields.iter().find(|f| f.name == "amount").unwrap().size,
        16
    );
    assert_eq!(s.preview[0].fields["note"], "a,b\r\n\"quoted\"");
    let plan = Mapping { log:false,
        format: p.clone(),
        name: "csv".into(),
        time_field: "time".into(),
        time_format: "unix_ms".into(),
        fields: vec![
            Column {
                name: "time".into(),
                kind: "uint".into(),
                size: 6,
                ..Default::default()
            },
            Column {
                name: "amount".into(),
                kind: "uint".into(),
                size: 16,
                ..Default::default()
            },
            Column {
                name: "note".into(),
                kind: "tstr".into(),
                size: 0,
                ..Default::default()
            },
            Column {
                name: "status".into(),
                kind: "uint".into(),
                size: 2,
                ..Default::default()
            },
        ],
    }
    .prepare()
    .unwrap();
    plan.document.validate().unwrap();
    assert!(
        plan.document.definitions()[0]
            .fields
            .iter()
            .any(|f| f.name == "amount" && f.size == 16)
    );
    let e = p
        .reader(text.as_bytes(), 1 << 20)
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    assert_eq!(plan.encode_event(&e, [0; 10]).unwrap().0, 1700000000000);
}
#[test]
fn delimiter_profiles_detect_and_validate_headers_nulls_and_width() {
    for delimiter in [',', '\t', ';', '|'] {
        let text = format!(
            "time{delimiter}value\n2026-01-01T00:00:00Z{delimiter}1\n2026-01-01T00:05:00Z{delimiter}2\n"
        );
        let s = Ports
            .sample(text.as_bytes(), Limits::default(), None)
            .unwrap();
        assert_eq!(s.profile.delimiter, delimiter.to_string());
        assert_eq!(s.records, 2);
    }
    let mut p = profile("delimited");
    p.header = false;
    p.columns = vec!["time".into(), "code".into(), "missing".into()];
    p.nulls = vec!["NA".into()];
    let s = sample("1700000000000,001,NA\n", p);
    assert_eq!(s.preview[0].fields["code"], "001");
    assert_eq!(
        s.fields.iter().find(|f| f.name == "code").unwrap().kind,
        "tstr"
    );
    assert_eq!(
        s.fields.iter().find(|f| f.name == "missing").unwrap().null,
        1
    );
    for bad in [
        "a,a\n1,2\n",
        "a,b\n1\n",
        "a,b\n1,\"unclosed\n",
        "a,b\n1,\"a\"junk\n",
    ] {
        assert!(
            !sample(bad, profile("delimited")).failures.is_empty(),
            "{bad}"
        );
    }
}
#[test]
fn fixed_columns_preserve_utf8_and_do_not_silently_cut_characters() {
    let mut p = profile("fixed");
    p.boundaries = vec![13, 17];
    p.columns = vec!["time".into(), "code".into(), "message".into()];
    p.trim = true;
    let s = sample("1700000000000ERR héllo\n", p.clone());
    assert!(s.failures.is_empty());
    assert_eq!(s.preview[0].fields["code"], "ERR");
    p.boundaries = vec![1];
    p.columns = vec![];
    assert!(!sample("éx\n", p).failures.is_empty());
}
#[test]
fn multiline_patterns_and_logfmt_are_bounded_and_named() {
    let mut p = profile("pattern");
    p.pattern = r"^(?P<time>\S+) (?P<level>\S+) (?P<message>[\s\S]*)$".into();
    p.start = r"^\d{4}-".into();
    let s = sample(
        "2026-01-01T00:00:00Z ERROR broken\n  at example:12\n2026-01-01T00:01:00Z INFO ok\n",
        p.clone(),
    );
    assert_eq!(s.records, 2);
    assert!(s.preview[0].fields["message"].contains("at example"));
    assert_eq!(s.time[0].field, "time");
    assert!(
        p.reader("orphan\n".as_bytes(), 100)
            .unwrap()
            .next()
            .is_err()
    );
    let s = sample(
        "time=1700000000000 code=200 message=\"two words\"\n",
        profile("logfmt"),
    );
    assert_eq!(s.preview[0].fields["message"], "two words");
    assert!(!sample("a=1 a=2\n", profile("logfmt")).failures.is_empty());
    assert!(
        p.reader("2026-01-01T00:00:00Z ERROR huge\n".as_bytes(), 8)
            .unwrap()
            .next()
            .is_err()
    );
}
#[test]
fn xml_event_path_attributes_entities_and_repeated_children() {
    let mut p = profile("xml");
    p.record = "/events/event".into();
    let text = "<events><event time=\"2026-01-01T00:00:00Z\"><value>42</value><tag>A &amp; B</tag><tag><![CDATA[<C>]]></tag></event><event time=\"2026-01-01T00:05:00Z\"><value>43</value></event></events>";
    let s = sample(text, p.clone());
    assert_eq!(s.records, 2, "{:?}", s.failures);
    assert_eq!(s.time[0].field, "@time");
    assert_eq!(s.preview[0].fields["tag"], "[A & B, <C>]");
    assert!(s.preview[0].raw.starts_with("<event "));
    let mut r = p.reader(text.as_bytes(), 1 << 20).unwrap();
    assert!(matches!(
        r.next().unwrap().unwrap().fields["tag"],
        Cell::List(_)
    ));
    for bad in [
        "<!DOCTYPE events SYSTEM 'file:///etc/passwd'><events/>",
        "<events><event><v>1</bad></event></events>",
        "<events><event><v>&unknown;</v></event></events>",
    ] {
        assert!(!sample(bad, p.clone()).failures.is_empty(), "{bad}")
    }
    assert!(p.reader(text.as_bytes(), 20).unwrap().next().is_err());
}
#[test]
fn syslog_modern_and_legacy_do_not_invent_time() {
    let p = profile("syslog");
    let s = sample(
        "<34>1 2026-01-01T00:00:00Z host app 42 msg [example@32473 key=\"a\\]b\"] hello\n",
        p.clone(),
    );
    assert_eq!(s.records, 1, "{:?}", s.failures);
    assert_eq!(s.preview[0].fields["severity"], "2");
    assert_eq!(s.preview[0].fields["data.example@32473.key"], "a]b");
    let text = "<34>Oct 11 22:14:15 host app: hello\n";
    assert!(!sample(text, p.clone()).failures.is_empty());
    let mut p = p;
    p.year = Some(2026);
    p.offset = Some("+00:00".into());
    let s = sample(text, p);
    assert_eq!(s.preview[0].fields["time"], "2026-10-11T22:14:15+00:00");
}
#[test]
fn incomplete_sample_never_advertises_a_partial_event() {
    let text = "a,b\n1,ok\n2,\"half";
    let err = Ports
        .sample_with(
            text.as_bytes(),
            Limits::default(),
            Some(5000),
            Some(profile("delimited")),
        )
        .unwrap_err();
    assert!(err.to_string().contains("entire supplied dataset"));
}

#[test]
fn review_numeric_text_and_ragged_arrays_using_every_row() {
    use serde_json::json;
    let input = concat!(
        r#"{"t":1,"spectrum":[[1.2,3.4],[5,6]],"payload":"[[1.2,3.4],[5,6]]","serial":"001","offset":"-12","mixed":[1,2]}"#,
        "\n",
        r#"{"t":2,"spectrum":[],"payload":"[]","serial":"002","offset":"127","mixed":[1,null]}"#,
        "\n",
        r#"{"t":3,"spectrum":[[-1.25,2e-2]],"payload":"[[-1.25,2e-2]]","offset":null,"mixed":[1,2]}"#,
        "\n"
    );
    let s = sample(input, profile("jsonl"));
    let field = |name: &str| s.fields.iter().find(|f| f.name == name).unwrap();
    let spec = field("spectrum").numeric_array.as_ref().unwrap();
    assert_eq!(spec.dimensions, [0, 2]);
    assert_eq!((spec.scale, spec.width), (2, 2));
    assert_eq!(field("payload").embedded_format, Some(data_seeds::ports::format::EmbeddedFormat::Json));
    assert_eq!(field("payload").kind, "tstr");
    assert_eq!(field("serial").numeric_text, None);
    assert_eq!(field("offset").numeric_text, Some(("int".into(), 1)));
    assert!(field("mixed").numeric_array.is_none());
    let decimal = sample(
        "{\"voltage\":\"1.25\",\"label\":\"1.250\"}\n",
        profile("jsonl"),
    );
    assert_eq!(
        decimal
            .fields
            .iter()
            .find(|f| f.name == "voltage")
            .unwrap()
            .numeric_text,
        Some(("float".into(), 4))
    );
    assert!(
        decimal
            .fields
            .iter()
            .find(|f| f.name == "label")
            .unwrap()
            .numeric_text
            .is_none()
    );
    let plan:Mapping = serde_json::from_value(json!({"name":"reading","time_field":"t","time_format":"unix_ms","format":{"embedded":{"payload":"json"}},"fields":[
        {"name":"t","kind":"uint","size":6},{"name":"payload","kind":"array","numeric_array":spec,"size":0},
        {"name":"offset","kind":"int","size":1}
    ]})).unwrap();
    let plan = plan.prepare().unwrap();
    for good in [
        r#"{"t":1,"payload":"[[-1.25,0.02]]","offset":"-12"}"#,
        r#"{"t":1,"payload":[[1.2,3.4]]}"#,
        r#"{"t":1,"payload":null}"#,
        r#"{"t":1}"#,
    ] {
        plan.encode(good.as_bytes(), [0; 10]).unwrap();
    }
    for bad in [
        r#"{"t":1,"payload":[[1,2,3]]}"#,
        r#"{"t":1,"payload":[[1.001,2]]}"#,
        r#"{"t":1,"payload":[[1.00000000000000000001,2]]}"#,
        r#"{"t":1,"payload":[[327.68,0]]}"#,
        r#"{"t":1,"payload":"[garbage"}"#,
        r#"{"t":1,"payload":[[1,null]]}"#,
    ] {
        assert!(
            plan.encode(bad.as_bytes(), [0; 10])
                .unwrap_err()
                .to_string()
                .contains("payload"),
            "{bad}"
        );
    }
    assert!(plan.encode(br#"{"t":1,"offset":"001"}"#, [0; 10]).is_err());
}

#[test]
fn signed_doc_validates_original_decimal_tokens_before_native_conversion() {
    let candidate = data_seeds::doc::source::Candidate::read(
        b"{\"machine\":{\"axis\":[[-1.25,0.5],[1,0]]}}\n".as_slice(),
        Limits::default(),
    )
    .unwrap();
    let document = candidate.document("machine_reading").unwrap();
    let rx = pil_codec::DefinitionDocument::from_pil(document.bytes().unwrap()).unwrap();
    let record = br#"{"machine":{"axis":[[-1.25,0.5],[1,0]]}}"#;
    let pill = rx.encode_json(record).unwrap();
    let decoded: serde_json::Value =
        serde_json::from_slice(&rx.decode_json(&pill).unwrap()).unwrap();
    assert_eq!(
        decoded,
        serde_json::from_slice::<serde_json::Value>(record).unwrap()
    );

    // The two literals below compare equal once cast to f64.
    let excess = br#"{"machine":{"axis":[[-1.25000000000000001,0.5]]}}"#;
    let error = rx.encode_json(excess).unwrap_err().to_string();
    assert!(
        error.contains("machine: axis[0][0]: Value exceeds the reviewed decimal precision"),
        "{error}"
    );
}

#[test]
fn reviewed_numeric_text_does_not_round_an_integer_through_float() {
    let mapping: Mapping = serde_json::from_value(serde_json::json!({
        "name":"reading","time_field":"t","time_format":"unix_ms",
        "fields":[{"name":"t","kind":"uint","size":6},{"name":"hz","kind":"float","size":8}]
    }))
    .unwrap();
    let plan = mapping.prepare().unwrap();
    assert!(
        plan.encode(br#"{"t":1,"hz":"9007199254740992"}"#, [0; 10])
            .is_ok()
    );
    assert!(
        plan.encode(br#"{"t":1,"hz":"9007199254740993"}"#, [0; 10])
            .is_err()
    );
}

#[test]
fn numeric_array_evidence_handles_empty_ragged_and_wide_fields() {
    let rows = concat!(
        r#"{"ragged":[[1,2],[3,4]],"empty":[],"wide":[-9223372036854775808],"invalid":"[[1,2]]"}"#, "\n",
        r#"{"ragged":[[1,2,3]],"empty":[[]],"wide":[9223372036854775807],"invalid":"[1,true]"}"#, "\n",
        r#"{"ragged":null,"empty":[],"wide":[],"invalid":null}"#, "\n",
    );
    let candidate = sample(rows, profile("jsonl"));
    let field = |name| candidate.fields.iter().find(|f| f.name == name).unwrap();
    let ragged = field("ragged").numeric_array.as_ref().unwrap();
    assert_eq!(ragged.dimensions, [0, 0]);
    assert_eq!(field("wide").numeric_array.as_ref().unwrap().width, 8);
    assert!(field("empty").numeric_array.is_none());
    let rgb = sample("{\"pixels\":[[0,127,255],[255,0,0]]}\n", profile("jsonl"));
    assert_eq!(rgb.fields[0].numeric_array.as_ref().unwrap().dimensions, [0, 3]);
    assert!(field("invalid").numeric_array.is_none());
    assert_eq!(field("invalid").kind, "tstr");
}

#[test]
fn reviewed_embedded_documents_use_the_native_value_pipeline() {
    use data_seeds::ports::format::EmbeddedFormat::*;
    use serde_json::{Value, json};
    let cases = [
        (
            Json,
            r#"{"id":"007","values":[1,2],"extra":null}"#,
            json!({"id":"007","values":[1,2],"extra":null}),
        ),
        (
            Yaml,
            "id: '007'\nvalues: [1, 2]\nextra: null",
            json!({"id":"007","values":[1,2],"extra":null}),
        ),
        (
            Toml,
            "id = '007'\nvalues = [1, 2]",
            json!({"id":"007","values":[1,2]}),
        ),
        (
            Xml,
            "<sensor id=\"007\"><unit>m</unit><reading>1</reading><reading>2</reading></sensor>",
            json!({"sensor":{"@id":"007","unit":"m","reading":["1","2"]}}),
        ),
        (
            Csv,
            "id,value\r\n007,\"north, west\"\r\n008,\"two\nlines\"\r\n",
            json!([{"id":"007","value":"north, west"},{"id":"008","value":"two\nlines"}]),
        ),
    ];
    for (format, text, expected) in cases {
        let lines = |value: &Value| {
            [
                json!({"t":1,"x":value}),
                json!({"t":2,"x":null}),
                json!({"t":3}),
            ]
            .map(|r| r.to_string() + "\n")
            .concat()
        };
        let input = lines(&json!(text));
        let literal = sample(&input, profile("jsonl"));
        let original = literal.fields.iter().find(|f| f.name == "x").unwrap();
        assert_eq!(original.kind, "tstr");
        assert_eq!(original.embedded_format, Some(format));
        let selected: Profile = serde_json::from_value(json!({"embedded":{"x":format}})).unwrap();
        let decoded = sample(&input, selected.clone());
        let native = sample(&lines(&expected), profile("jsonl"));
        assert_eq!(
            serde_json::to_value(&decoded.fields).unwrap(),
            serde_json::to_value(&native.fields).unwrap()
        );
        let plan =
            |p: Profile| {
                serde_json::from_value::<Mapping>(json!({
            "name":"reading","time_field":"t","time_format":"unix_ms","format":p,
            "fields":[{"name":"t","kind":"uint","size":6},{"name":"x","kind":"any","size":0}]
        })).unwrap().prepare().unwrap()
            };
        let typed = plan(selected);
        let direct = plan(profile("jsonl"));
        assert_eq!(
            typed.document.bytes().unwrap(),
            direct.document.bytes().unwrap()
        );
        for (encoded, plain) in input.lines().zip(lines(&expected).lines()) {
            assert_eq!(
                typed.encode(encoded.as_bytes(), [1; 10]).unwrap(),
                direct.encode(plain.as_bytes(), [1; 10]).unwrap()
            );
        }
        let invalid = input + &json!({"t":4,"x":"ordinary prose"}).to_string() + "\n";
        let mixed = sample(&invalid, profile("jsonl"));
        assert_eq!(
            mixed
                .fields
                .iter()
                .find(|f| f.name == "x")
                .unwrap()
                .embedded_format,
            None
        );
        assert!(
            typed
                .encode(invalid.lines().last().unwrap().as_bytes(), [1; 10])
                .unwrap_err()
                .to_string()
                .contains("field x")
        );
    }
}

#[test]
fn embedded_review_respects_nested_fields_and_format_boundaries() {
    use data_seeds::ports::format::{EmbeddedFormat::*, Event, embedded::apply_event};
    use serde_json::json;
    let selected: Profile =
        serde_json::from_value(json!({"embedded":{"devices":{"body":"json"}}})).unwrap();
    let mut row=Event::json(br#"{"devices":[{"body":"{\"a\":1234567890123456789012}","comment":"[2]"},{"body":null},{}]}"#).unwrap();
    apply_event(&selected.embedded, &mut row).unwrap();
    assert_eq!(
        row.fields["devices"].preview(),
        r#"[{"body":{"a":1234567890123456789012},"comment":"[2]"},{"body":null},{}]"#
    );
    for (f, s) in [
        (Json, r#"{"nested":{"k":1,"k":2}}"#),
        (Yaml, "k: 1\nk: 2"),
        (Yaml, "---\na: 1\n---\nb: 2"),
        (Yaml, "a: &a [0]\nb: *a"),
        (Toml, "a = 1\na = 2"),
        (Csv, "a,b\n1,\"unterminated"),
        (Csv, "x,x\n1,2"),
        (Csv, "a,b\n1,2,3"),
        (Xml, "<a>before<b/>after</a>"),
        (Xml, "<!DOCTYPE a [<!ENTITY b 'hi'>]><a>&b;</a>"),
    ] {
        assert!(f.decode(s).is_err(), "{f:?} accepted {s}");
    }
}

#[test]
fn compatible_embedded_formats_are_resolved_across_the_complete_column() {
    use data_seeds::ports::format::EmbeddedFormat;
    use serde_json::json;
    let yaml = "code: audit";
    let json = r#"{"code":"audit"}"#;
    for values in [[yaml, json], [json, yaml]] {
        let rows = values.map(|v| json!({"payload": v}).to_string() + "\n").concat();
        let observation = sample(&rows, profile("jsonl"));
        assert_eq!(observation.fields[0].embedded_format, Some(EmbeddedFormat::Yaml));
        let typo = serde_json::from_value(json!({"embedded":{"paylod":"yaml"}})).unwrap();
        let error = Ports.sample_with(rows.as_bytes(), Limits::default(), None, Some(typo)).unwrap_err();
        assert!(error.to_string().contains("Unknown embedded source field paylod"));
    }
}
