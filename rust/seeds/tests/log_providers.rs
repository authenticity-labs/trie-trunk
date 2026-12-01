//! Cross-check transforms against native setters and full PIL bytes, including
//! the provider values that cannot be reconstructed from canonical fields.
use ciborium::Value;
use data_seeds::{
    SeedDefinition,
    seed::log::{Provider, ProviderPlan, Style},
};

fn map(entries: impl IntoIterator<Item = (&'static str, Value)>) -> Value {
    Value::Map(entries.into_iter().map(|(k, v)| (k.into(), v)).collect())
}

#[test]
fn database_bounds_clocks_and_extensions() {
    let def = SeedDefinition::read(include_bytes!("../../../definitions/log.db.rx")).unwrap();
    let native = def.logger(Style::Trunk).unwrap();
    let dd = ProviderPlan::new(&def, Provider::Datadog).unwrap();
    let otel = ProviderPlan::new(&def, Provider::OpenTelemetry).unwrap();
    let ns = 1_800_000_000_000_000_000;
    let entropy = &[7; 10];
    let mut event = native.event(ns, entropy).unwrap();
    event
        .set("system", "postgresql")
        .unwrap()
        .set("duration", 23u64)
        .unwrap()
        .set("port", 65535)
        .unwrap()
        .set("rows", u64::MAX)
        .unwrap();
    let expected = event.encode().unwrap();
    // Check the actual PIL slices across every adaptive width boundary.
    let rows = def.prescription().field_ordinal("rows").unwrap();
    let mut decoder = def.prescription().decoder();
    for (count, width) in [(0, 1), (256, 2), (65_536, 4), (u64::MAX, 8)] {
        let mut sample = native.event(ns, entropy).unwrap();
        sample
            .set("system", "postgresql")
            .unwrap()
            .set("rows", count)
            .unwrap();
        let pil = sample.encode().unwrap();
        let record = decoder.read(&pil).unwrap();
        let pil_codec::api::FieldBytes::Bytes(bytes) = record.field(rows).unwrap() else {
            panic!("missing row count")
        };
        assert_eq!(bytes.len(), width);
    }
    let dd_record = |duration: u64, port: u64| {
        map([
            ("db.system", "postgresql".into()),
            ("duration", duration.into()),
            ("port", port.into()),
            ("rows", u64::MAX.into()),
        ])
    };
    assert_eq!(
        dd.encode(dd_record(23000, 65535), ns, entropy).unwrap(),
        expected
    );
    assert!(dd.encode(dd_record(23001, 65535), ns, entropy).is_err());
    assert!(dd.encode(dd_record(23000, 65536), ns, entropy).is_err());
    assert!(dd.encode(map([]), ns, entropy).is_err());

    let record = |level: u8, text: &str, stamp: u64| {
        map([
            ("Timestamp", stamp.into()),
            ("SeverityNumber", level.into()),
            ("SeverityText", text.into()),
            ("TraceId", Value::Bytes(vec![3; 16])),
            (
                "Attributes",
                map([
                    ("db.system.name", "postgresql".into()),
                    ("vendor.key", false.into()),
                ]),
            ),
        ])
    };
    for label in ["INFO", "provider custom"] {
        // Extensions may legitimately retain the provider container's original name.
        let pil = otel.encode(record(9, label, ns), ns, entropy).unwrap();
        let mut reader = def.prescription().decoder();
        let row = reader.read(&pil).unwrap();
        let custom = def.prescription().field_ordinal("attributes").unwrap();
        let pil_codec::api::NativeValue::Composite(value) = row.native_value(custom).unwrap()
        else {
            panic!("missing extensions")
        };
        let fields = value.as_array().unwrap()[0].as_map().unwrap();
        assert!(fields.contains(&("Attributes".into(), map([("vendor.key", false.into())]))));
        assert_eq!(
            fields
                .iter()
                .any(|(k, _)| k.as_text() == Some("SeverityText")),
            label != "INFO"
        );
    }
    assert!(otel.encode(record(25, "INFO", ns), ns, entropy).is_err());
    assert!(otel.encode(record(9, "INFO", ns + 1), ns, entropy).is_err());
    let mut native_event = native.event(ns, entropy).unwrap();
    native_event
        .set("system", "pg")
        .unwrap()
        .set("level", 9)
        .unwrap();
    assert_eq!(
        otel.encode(
            map([
                ("Attributes", map([("db.system.name", "pg".into())])),
                ("SeverityText", "INFO".into())
            ]),
            ns,
            entropy
        )
        .unwrap(),
        native_event.encode().unwrap()
    );
}

#[test]
fn http_mapping_keeps_original_method_and_checks_status() {
    let def = SeedDefinition::read(include_bytes!("../../../definitions/log.http.rx")).unwrap();
    let otel = ProviderPlan::new(&def, Provider::OpenTelemetry).unwrap();
    let dd = ProviderPlan::new(&def, Provider::Datadog).unwrap();
    let header = map([(
        "Attributes",
        map([
            ("http.request.method", "_OTHER".into()),
            ("http.request.method_original", "PROPFIND".into()),
        ]),
    )]);
    let pil = otel.encode(header, 0, &[1; 10]).unwrap();
    let mut reader = def.prescription().decoder();
    let row = reader.read(&pil).unwrap();
    let i = def.prescription().field_ordinal("method").unwrap();
    assert!(matches!(
        row.native_value(i).unwrap(),
        pil_codec::api::NativeValue::Scalar(pil_codec::Value::String("PROPFIND"))
    ));
    let i = def.prescription().field_ordinal("attributes").unwrap();
    let pil_codec::api::NativeValue::Composite(value) = row.native_value(i).unwrap() else {
        panic!("missing original provider data")
    };
    assert_eq!(
        value,
        Value::Array(vec![map([(
            "Attributes",
            map([("http.request.method", "_OTHER".into())])
        )])])
    );
    let record = |s: &str| {
        map([
            ("http.method", "GET".into()),
            ("http.status_code", s.into()),
        ])
    };
    assert!(dd.encode(record("200"), 0, &[1; 10]).is_ok());
    assert!(dd.encode(record("600"), 0, &[1; 10]).is_err());
    assert!(dd.encode(record("2O0"), 0, &[1; 10]).is_err());
}
