use data_seeds::{doc, Field, SeedDefinition, MemoryBudget, Predicate, summaries::*};
fn definition() -> std::sync::Arc<SeedDefinition> {
    let doc=doc::new("column-test").field(Field::new("duration").r#type("uint").size(4).annotation("@unit(us)").annotation("#summ(numeric)")).sign().unwrap();
    SeedDefinition::prescribe(&doc).unwrap()
}
fn reader() -> SummaryReader {
    let plan=definition().summaries(288).unwrap();let mut day=plan.accumulator(0).unwrap();
    for (time,value) in [(0,10u32),(300_000,30)] {day.ingest(time,value,|v,s|{s.set_uint("duration",v)?;Ok(())}).unwrap();}
    day.complete(day.end()).unwrap();let mut storage=SummaryBox::new(plan.layout().clone()).unwrap();storage.append(day.seal().unwrap()).unwrap().commit().unwrap();
    SummaryReader::open(storage.bytes().unwrap().to_vec(),0).unwrap()
}
#[test]
fn column_report_reuses_values_after_reader_release_and_releases_budget() {
    let budget=MemoryBudget::new(1_000_000);let mut source=reader();
    let mut report=SummaryReport::new(0,86_400_000,3_600_000,"duration").unwrap().memory_budget(budget.clone()).unwrap();
    // Reverse delivery preserves source/time ordering.
    report.consume(&mut source,"demo/service/resource",300_000,86_400_000,&Predicate::All).unwrap();
    report.consume(&mut source,"demo/service/resource",0,300_000,&Predicate::All).unwrap();
    assert!(report.consume(&mut source,"demo/service/resource",0,300_000,&Predicate::All).is_err());
    drop(source);let result=report.finish().unwrap();
    assert_eq!(result["dashboard"]["totals"]["events"],2);assert_eq!(result["dashboard"]["totals"]["average"],20.0);
    assert_eq!(report.finish().unwrap(),result);assert!(budget.used()>0);drop(report);assert_eq!(budget.used(),0);
}
#[test]
fn column_admission_failure_releases_partial_columns() {
    let budget=MemoryBudget::new(3000);let mut source=reader();
    let mut report=SummaryReport::new(0,86_400_000,3_600_000,"duration").unwrap().memory_budget(budget.clone()).unwrap();
    assert!(report.consume(&mut source,"demo/service/resource",0,86_400_000,&Predicate::All).is_err());
    assert_eq!(budget.used(),0);assert_eq!(report.finish().unwrap()["dashboard"]["totals"]["events"],0);
}

#[cfg(feature="registration")]
#[test]
fn table_reduces_ingested_classes_with_exact_coverage_and_poisoned_failures() {
    use serde_json::json;
    let plan=json!({"source":"events","relational":{"selection":[
        {"field":"duration","alias":"duration"},
        {"function":"count","alias":"count"},
        {"field":"duration","function":"sum","alias":"sum"},
        {"field":"duration","function":"avg","alias":"avg"}],"groupBy":["duration"]}});
    let coverage=||vec![Coverage{source:"test".into(),definition:"rx".into(),time:0,count:2}];
    let mut table=SummaryTable::new(&plan,coverage(),0,86_400_000).unwrap();
    table.read(&mut reader(),"test","rx").unwrap();
    let result=table.finish().unwrap();
    assert_eq!(result["rows"],json!([
        [{"$integer":"10"},{"$integer":"1"},{"$integer":"10"},10.0],
        [{"$integer":"30"},{"$integer":"1"},{"$integer":"30"},30.0]
    ]));
    assert!(table.finish().is_err());
    let mut table=SummaryTable::new(&plan,coverage(),0,86_400_000).unwrap();
    assert!(table.finish().is_err());
    table.read(&mut reader(),"test","rx").unwrap();
    assert!(table.read(&mut reader(),"test","rx").is_err());
    assert!(table.finish().is_err());
    let mut bad=coverage();bad[0].count=3;
    let mut table=SummaryTable::new(&plan,bad,0,86_400_000).unwrap();
    table.read(&mut reader(),"test","rx").unwrap();
    assert!(table.finish().is_err());
    assert_eq!(table.remaining().unwrap(), vec![("test".into(), "rx".into(), vec![(0, 3_600_000)])]);

    let def = definition();
    let mut pack = def.fill(3).unwrap();
    for duration in [10u32, 30, 30] {
        let mut seed = def.seed();
        seed.set_uint("duration", duration).unwrap();
        pack.load(seed).unwrap();
    }
    pack.seal().unwrap();
    let mut packs = data_seeds::Packs::new();
    packs.pack(def.open(pack.into_bytes().unwrap()).unwrap());
    let batch = packs.query(table.event_query()).unwrap().fetch(3).unwrap();
    table.events(&batch).unwrap();
    assert_eq!(table.finish().unwrap()["rows"], json!([
        [{"$integer":"10"},{"$integer":"1"},{"$integer":"10"},10.0],
        [{"$integer":"30"},{"$integer":"2"},{"$integer":"60"},30.0]
    ]));
}

#[cfg(feature="registration")]
#[test]
fn table_admission_failure_is_not_a_partial_result() {
    let plan=serde_json::json!({"source":"summaries","relational":{"selection":[],"groupBy":null}});
    let budget=MemoryBudget::new(128);
    let mut table=SummaryTable::new(&plan,vec![Coverage{source:"test".into(),definition:"rx".into(),time:0,count:2}],0,86_400_000).unwrap().memory_budget(budget.clone());
    assert!(table.read(&mut reader(),"test","rx").is_err());
    assert!(table.finish().is_err());drop(table);assert_eq!(budget.used(),0);
}

#[cfg(feature="registration")]
#[test]
fn table_only_reduces_timeline_selected_hours() {
    let plan=serde_json::json!({"source":"summaries","relational":{"selection":[{"field":"count","function":"sum","alias":"count"}],"groupBy":[]}});
    let mut table=SummaryTable::new(&plan,vec![Coverage{source:"test".into(),definition:"rx".into(),time:3_600_000,count:0}],0,86_400_000).unwrap();
    table.read(&mut reader(),"test","rx").unwrap();
    assert_eq!(table.finish().unwrap()["rows"],serde_json::json!([[{"$integer":"0"}]]));
}

#[cfg(feature = "registration")]
#[test]
fn summary_count_column_distinguishes_empty_periods_from_no_periods() {
    use serde_json::json;
    let plan = json!({"source":"summaries","relational":{"selection":[
        {"function":"count","alias":"periods"},
        {"function":"count","field":"count","alias":"available"},
        {"function":"sum","field":"count","alias":"events"}
    ],"groupBy":[]}});
    for (hours, periods, total) in [
        (vec![(0, 2), (3_600_000, 0)], 24, json!({"$integer":"2"})),
        (vec![(3_600_000, 0)], 12, json!({"$integer":"0"})),
        (vec![], 0, serde_json::Value::Null),
    ] {
        let coverage = hours.into_iter().map(|(time, count)| Coverage {
            source: "test".into(), definition: "rx".into(), time, count,
        }).collect();
        let mut table = SummaryTable::new(&plan, coverage, 0, 7_200_000).unwrap();
        table.read(&mut reader(), "test", "rx").unwrap();
        let rows = json!({"$integer": periods.to_string()});
        assert_eq!(table.finish().unwrap()["rows"], json!([[rows, rows, total]]));
    }
}

#[cfg(feature="query-language")]
#[test]
fn sql_summary_table_binds_text_literals_to_source_units() {
    use serde_json::json;
    let plan=data_seeds::language::parse("SELECT duration, COUNT(*) AS n FROM events WHERE duration > '0.02 ms' GROUP BY duration", &["duration".into()]).unwrap();
    let plan=&plan["plan"];
    let mut table=SummaryTable::new(plan,vec![Coverage{source:"test".into(),definition:"rx".into(),time:0,count:2}],0,86_400_000).unwrap();
    table.read(&mut reader(),"test","rx").unwrap();
    assert!(table.remaining().unwrap().is_empty());
    assert_eq!(table.finish().unwrap()["rows"], json!([[{"$integer":"30"},{"$integer":"1"}]]));
}

#[cfg(feature = "query-language")]
#[test]
fn having_combines_periods_and_residual_events_before_filtering() {
    use serde_json::json;
    let solve = |sql: &str, end: u64| {
        let parsed = data_seeds::language::parse(sql, &["duration".into()]).unwrap();
        let coverage = vec![Coverage { source: "test".into(), definition: "rx".into(), time: 0, count: 2 }];
        let mut table = SummaryTable::new(&parsed["plan"], coverage, 0, end).unwrap();
        table.read(&mut reader(), "test", "rx").unwrap();
        table
    };
    // The periods contribute 10 and 30. Neither passes the threshold alone.
    let sql = "SELECT COUNT(*) AS n FROM events HAVING SUM(duration) > 35";
    let expected = json!([[{"$integer":"2"}]]);
    let mut full = solve(sql, 600_000);
    assert!(full.remaining().unwrap().is_empty());
    assert_eq!(full.finish().unwrap()["rows"], expected);

    let mut partial = solve(sql, 300_001);
    assert_eq!(partial.remaining().unwrap(), vec![("test".into(), "rx".into(), vec![(300_000, 300_001)])]);
    let def = definition();
    let mut pack = def.fill(1).unwrap();
    let mut seed = def.seed();
    seed.set_uint("duration", 30u32).unwrap();
    pack.load(seed).unwrap();
    pack.seal().unwrap();
    let mut packs = data_seeds::Packs::new();
    packs.pack(def.open(pack.into_bytes().unwrap()).unwrap());
    let batch = packs.query(partial.event_query()).unwrap().fetch(1).unwrap();
    partial.events(&batch).unwrap();
    assert_eq!(partial.finish().unwrap()["rows"], expected);

    let mut rejected = solve("SELECT COUNT(*) AS n FROM events HAVING SUM(duration) > 40", 600_000);
    assert!(rejected.remaining().unwrap().is_empty());
    assert_eq!(rejected.finish().unwrap()["rows"], json!([]));
}

#[cfg(feature = "query-language")]
#[test]
fn categorical_group_counts_require_complete_periods_and_preserve_presence() {
    use serde_json::json;
    let document = doc::new("alerts")
        .field(Field::new("sensor").closed_enum("tstr", ["AWFI", "WFI"].map(Into::into))
            .annotation("#summ(categorical)"))
        .sign().unwrap();
    let def = SeedDefinition::prescribe(&document).unwrap();
    let plan = def.summaries(288).unwrap();
    let mut day = plan.accumulator(0).unwrap();
    for (i, value) in ["AWFI", "AWFI", "WFI", "null", "absent"].into_iter().enumerate() {
        day.ingest(i as u64, value, |value, seed| {
            match value {
                "null" => { seed.set_null("sensor")?; }
                "absent" => {}
                label => { seed.set_enum("sensor", label.into())?; }
            }
            Ok(())
        }).unwrap();
    }
    day.complete(day.end()).unwrap();
    let bytes = day.seal().unwrap().bytes().to_vec();
    let mut reader = SummaryReader::pack(plan.layout().clone(), bytes, 0).unwrap();
    let sql = |condition: &str| data_seeds::language::parse(
        &format!("SELECT sensor, COUNT(*) AS n, COUNT(sensor) AS valued FROM events {condition} GROUP BY sensor"),
        &["sensor".into()]).unwrap()["plan"].clone();
    let table = |plan: &serde_json::Value, end| SummaryTable::new(plan, vec![Coverage {
        source:"alerts".into(), definition:"rx".into(), time:0, count:5,
    }], 0, end).unwrap();
    let mut exact = table(&sql(""), 300_000);
    exact.read(&mut reader, "alerts", "rx").unwrap();
    assert!(exact.remaining().unwrap().is_empty());
    let output = exact.finish().unwrap();
    let rows = output["rows"].as_array().unwrap();
    for (key, count, valued) in [(json!("AWFI"),2,2),(json!("WFI"),1,1),(json!(null),1,0),(json!({"$absent":true}),1,0)] {
        assert!(rows.contains(&json!([key, {"$integer":count.to_string()}, {"$integer":valued.to_string()}])));
    }
    assert_eq!(rows.len(),4);
    for (query,end) in [(sql(""),3), (sql("WHERE sensor = 'AWFI'"),300_000)] {
        let mut partial = table(&query,end);
        partial.read(&mut reader,"alerts","rx").unwrap();
        assert_eq!(partial.remaining().unwrap(),vec![("alerts".into(),"rx".into(),vec![(0,end)])]);
    }
}

#[cfg(feature = "query-language")]
#[test]
fn boolean_aggregates_preserve_unknown_across_summary_and_event_inputs() {
    use data_seeds::language::parse;
    use serde_json::json;
    let document = doc::new("checks")
        .field(Field::new("flag").r#type("bool").annotation("#summ(boolean)"))
        .sign().unwrap();
    let def = SeedDefinition::prescribe(&document).unwrap();
    let layout = def.summaries(288).unwrap();
    let mut day = layout.accumulator(0).unwrap();
    // The first period has one true and one explicit null. False arrives later.
    for (time, value) in [(0, Some(true)), (1, None), (300_000, Some(false))] {
        day.ingest(time, value, |value, seed| {
            if let Some(value) = value { seed.set_bool("flag", value)?; } else { seed.set_null("flag")?; }
            Ok(())
        }).unwrap();
    }
    day.complete(day.end()).unwrap();
    let mut reader = SummaryReader::pack(layout.layout().clone(), day.seal().unwrap().bytes().to_vec(), 0).unwrap();
    let mut table = |sql: &str, end| {
        let plan = parse(sql, &["flag".into()]).unwrap();
        let coverage = vec![Coverage { source: "checks".into(), definition: "v1".into(), time: 0, count: 3 }];
        let mut table = SummaryTable::new(&plan["plan"], coverage, 0, end).unwrap();
        table.read(&mut reader, "checks", "v1").unwrap();
        table
    };
    let sql = "SELECT EVERY(flag) AS all_true, BOOL_OR(flag) AS any_true FROM events";
    let mut exact = table(sql, 600_000);
    assert!(exact.remaining().unwrap().is_empty());
    assert_eq!(exact.finish().unwrap()["rows"], json!([[false, true]]));
    let mut distinct = table("SELECT EVERY(DISTINCT flag), BOOL_AND(DISTINCT flag), BOOL_OR(DISTINCT flag) FROM events", 600_000);
    assert!(distinct.remaining().unwrap().is_empty());
    assert_eq!(distinct.finish().unwrap()["rows"], json!([[false, false, true]]));
    let mut groups = table("SELECT flag, BOOL_AND(flag), BOOL_OR(flag) FROM events GROUP BY flag HAVING BOOL_AND(flag) IS NOT FALSE ORDER BY flag", 600_000);
    assert!(groups.remaining().unwrap().is_empty());
    assert_eq!(groups.finish().unwrap()["rows"], json!([[true,true,true],[null,null,null]]));

    let mut mixed = table(sql, 300_001);
    assert_eq!(mixed.remaining().unwrap()[0].2, [(300_000, 300_001)]);
    let mut seed = def.seed();
    seed.set_bool("flag", false).unwrap();
    let mut pack = def.fill(1).unwrap();
    pack.load(seed).unwrap();
    pack.seal().unwrap();
    let mut packs = data_seeds::Packs::new();
    packs.pack(def.open(pack.into_bytes().unwrap()).unwrap());
    let batch = packs.query(mixed.event_query()).unwrap().fetch(1).unwrap();
    mixed.events(&batch).unwrap();
    assert_eq!(mixed.finish().unwrap()["rows"], json!([[false, true]]));
}

#[cfg(feature = "query-language")]
#[test]
fn aggregate_filters_combine_proved_periods_with_residual_rows() {
    use serde_json::json;
    let definition = definition();
    let mut plan = data_seeds::language::parse(
        "SELECT COUNT(*) AS total, COUNT(*) FILTER (WHERE duration > 15) AS above, \
         SUM(duration) FILTER (WHERE duration <= 15) AS low_sum, \
         COUNT(DISTINCT duration) FILTER (WHERE duration > 15) AS kinds \
         FROM events HAVING COUNT(*) FILTER (WHERE duration > 15) = 1",
        &["duration".into()]).unwrap()["plan"].take();
    let check = |plan: &serde_json::Value, end: u64| {
        let coverage = vec![Coverage { source: "test".into(), definition: "rx".into(), time: 0, count: 2 }];
        let mut table = SummaryTable::new(plan, coverage, 0, end).unwrap();
        table.read(&mut reader(), "test", "rx").unwrap();
        table
    };
    let expected = json!([[{"$integer":"2"},{"$integer":"1"},{"$integer":"10"},{"$integer":"1"}]]);
    let mut whole = check(&plan, 600_000);
    assert!(whole.remaining().unwrap().is_empty());
    assert_eq!(whole.finish().unwrap()["rows"], expected);
    let mut partial = check(&plan, 300_001);
    assert_eq!(partial.remaining().unwrap()[0].2, [(300_000, 300_001)]);
    let mut seed = definition.seed();
    seed.set_uint("duration",30u32).unwrap();
    let mut pack = definition.fill(1).unwrap();
    pack.load(seed).unwrap();
    pack.seal().unwrap();
    let mut packs = data_seeds::Packs::new();
    packs.pack(definition.open(pack.into_bytes().unwrap()).unwrap());
    let batch = packs.query(partial.event_query()).unwrap().fetch(1).unwrap();
    partial.events(&batch).unwrap();
    assert_eq!(partial.finish().unwrap()["rows"], expected);

    plan = data_seeds::language::parse(
        "SELECT duration, COUNT(*) FILTER (WHERE duration > 15) AS n FROM events GROUP BY duration ORDER BY duration",
        &["duration".into()]).unwrap()["plan"].take();
    let mut grouped = check(&plan, 600_000);
    assert!(grouped.remaining().unwrap().is_empty());
    assert_eq!(grouped.finish().unwrap()["rows"],json!([
        [{"$integer":"10"},{"$integer":"0"}], [{"$integer":"30"},{"$integer":"1"}]
    ]));
}

#[cfg(feature = "query-language")]
#[test]
fn conditional_scan_uses_only_proven_input_counts() {
    use serde_json::json;
    let def = definition();
    let summary = def.summaries(288).unwrap();
    let values = [Some(10u32), Some(20), Some(30), None, None];
    let mut day = summary.accumulator(0).unwrap();
    let mut builder = def.fill(values.len()).unwrap();
    for (i, value) in values.into_iter().enumerate() {
        let fill = |seed: &mut data_seeds::Seed| -> Result<(), data_seeds::Error> {
            if let Some(value) = value {
                seed.set_uint("duration", value)?;
            } else if i == 3 {
                seed.set_null("duration")?;
            }
            Ok(())
        };
        day.ingest(0, (), |(), s| fill(s)).unwrap();
        let mut seed = def.seed();
        fill(&mut seed).unwrap();
        builder.load(seed).unwrap();
    }
    day.complete(day.end()).unwrap();
    let mut storage = SummaryBox::new(summary.layout().clone()).unwrap();
    storage.append(day.seal().unwrap()).unwrap().commit().unwrap();
    builder.seal().unwrap();
    let mut packs = data_seeds::Packs::new();
    packs.pack(def.open(builder.into_bytes().unwrap()).unwrap());
    let sql = "SELECT COUNT(*) AS total, COUNT(*) FILTER (WHERE duration > 15) AS n, \
               SUM(duration) FILTER (WHERE duration > 15) AS s FROM events";
    let plan = data_seeds::language::parse(sql, &["duration".into()]).unwrap();
    for (end, has_summary, pushdown, send_all) in [
        (300_000, true, true, false),
        (300_000, true, true, true),
        (299_999, true, false, false),
        (300_000, false, false, false),
    ] {
        let mut table = SummaryTable::new(&plan["plan"], vec![Coverage {
            source: "src".into(), definition: "rx".into(), time: 0, count: 5,
        }], 0, end).unwrap();
        if has_summary {
            let mut reader = SummaryReader::open(storage.bytes().unwrap().to_vec(), 0).unwrap();
            table.read(&mut reader, "src", "rx").unwrap();
        }
        assert_eq!(table.remaining().unwrap()[0].2, [(0, end)]);
        let batch = packs.query(table.event_query()).unwrap().fetch(5).unwrap();
        assert_eq!(batch.len(), if pushdown { 2 } else { 5 });
        if send_all {
            // External batch producers may supply every row in the residual range.
            let all = packs.query(data_seeds::Query::new()).unwrap().fetch(5).unwrap();
            table.events(&all).unwrap();
        } else {
            table.events(&batch).unwrap();
        }
        assert_eq!(table.finish().unwrap()["rows"], json!([[{"$integer":"5"},{"$integer":"2"},{"$integer":"50"}]]));
    }
}

#[cfg(feature = "query-language")]
#[test]
fn numeric_distinct_unions_summaries_and_event_batches() {
    use serde_json::json;
    let def = definition();
    let layout = def.summaries(288).unwrap();
    let mut day = layout.accumulator(0).unwrap();
    // Two valued observations identify both extrema. The next period repeats
    // one of them. The last period has an intermediate value the extrema hide.
    let periods = [vec![Some(10u32), None, Some(20)], vec![Some(10); 2],
                   vec![Some(10), Some(15), Some(20), Some(15)]];
    for (i, period) in periods.iter().enumerate() {
        for &v in period {
            day.ingest(i as u64 * 300_000, v, |v, seed| {
                if let Some(n) = v { seed.set_uint("duration", n)?; }
                else { seed.set_null("duration")?; }
                Ok(())
            }).unwrap();
        }
    }
    day.complete(day.end()).unwrap();
    let mut reader = SummaryReader::pack(layout.layout().clone(), day.seal().unwrap().bytes().to_vec(), 0).unwrap();
    let sql = "SELECT COUNT(DISTINCT duration) AS n, SUM(DISTINCT duration) AS s, AVG(DISTINCT duration) AS a, \
               SUM(DISTINCT duration) FILTER (WHERE duration > 12) AS filtered FROM events \
               HAVING AVG(DISTINCT duration) >= 15";
    let plan = data_seeds::language::parse(sql, &["duration".into()]).unwrap();
    let table = |end| SummaryTable::new(&plan["plan"], vec![Coverage {
        source: "src".into(), definition: "rx".into(), time: 0, count: 9,
    }], 0, end).unwrap();
    // Without the independent FILTER, both early periods can be answered in full.
    let unfiltered = data_seeds::language::parse("SELECT COUNT(DISTINCT duration), SUM(DISTINCT duration), AVG(DISTINCT duration) FROM events",
        &["duration".into()]).unwrap();
    let mut exact = SummaryTable::new(&unfiltered["plan"], vec![Coverage {
        source: "src".into(), definition: "rx".into(), time: 0, count: 9,
    }], 0, 600_000).unwrap();
    exact.read(&mut reader, "src", "rx").unwrap();
    assert!(exact.remaining().unwrap().is_empty());
    assert_eq!(exact.finish().unwrap()["rows"], json!([[{"$integer":"2"},{"$integer":"30"},15.0]]));

    let mut mixed = table(900_000);
    mixed.read(&mut reader, "src", "rx").unwrap();
    let ranges = mixed.remaining().unwrap();
    assert_eq!(ranges[0].2, vec![(0, 300_000), (600_000, 900_000)]);
    for i in [0, 2] {
        let mut builder = def.fill(periods[i].len()).unwrap();
        for &v in &periods[i] {
            let mut seed = def.seed();
            if let Some(n) = v { seed.set_uint("duration", n).unwrap(); }
            else { seed.set_null("duration").unwrap(); }
            builder.load(seed).unwrap();
        }
        builder.seal().unwrap();
        let mut packs = data_seeds::Packs::new();
        packs.pack(def.open(builder.into_bytes().unwrap()).unwrap());
        let batch = packs.query(mixed.event_query()).unwrap().fetch(16).unwrap();
        mixed.events(&batch).unwrap();
    }
    assert_eq!(mixed.finish().unwrap()["rows"], json!([[{"$integer":"3"},{"$integer":"45"},15.0,{"$integer":"35"}]]));
}

#[cfg(feature = "query-language")]
#[test]
fn paired_fields_read_only_unresolved_periods() {
    use data_seeds::{Packs, Seed};
    let numeric = |name| Field::new(name).r#type("uint").size(4).annotation("#summ(numeric)");
    let def = SeedDefinition::prescribe(&doc::new("readings").field(numeric("measured"))
        .field(numeric("threshold")).sign().unwrap()).unwrap();
    let plan = def.summaries(288).unwrap();
    let mut day = plan.accumulator(0).unwrap();
    let periods = [[(11u32, 4u32), (12, 3)], [(1, 7), (2, 8)], [(2, 5), (8, 3)]];
    let fill = |(a, b), s: &mut Seed| -> Result<(), data_seeds::Error> {
        s.set_uint("measured", a)?;
        s.set_uint("threshold", b)?;
        Ok(())
    };
    for (i, pairs) in periods.iter().enumerate() {
        for &pair in pairs { day.ingest(i as u64 * SUMMARY_PERIOD_MS, pair, fill).unwrap(); }
    }
    day.complete(day.end()).unwrap();
    let mut stored = SummaryBox::new(plan.layout().clone()).unwrap();
    stored.append(day.seal().unwrap()).unwrap().commit().unwrap();
    let sql = "SELECT COUNT(*) AS n FROM events WHERE measured > threshold";
    let compiled = data_seeds::language::parse(sql, &["measured".into(), "threshold".into()]).unwrap();
    let mut table = SummaryTable::new(&compiled["plan"], vec![Coverage {
        source: "src".into(), definition: "rx".into(), time: 0, count: 6,
    }], 0, 900_000).unwrap();
    let mut reader = SummaryReader::open(stored.bytes().unwrap().to_vec(), 0).unwrap();
    table.read(&mut reader, "src", "rx").unwrap();
    assert_eq!(table.remaining().unwrap(), vec![("src".into(), "rx".into(), vec![(600_000, 900_000)])]);
    let mut events = def.fill(2).unwrap();
    for pair in periods[2] { events.load(def.ingest(pair, fill).unwrap()).unwrap(); }
    events.seal().unwrap();
    let mut packs = Packs::new();
    packs.pack(def.open(events.into_bytes().unwrap()).unwrap());
    let batch = packs.query(table.event_query()).unwrap().fetch(2).unwrap();
    table.events(&batch).unwrap();
    assert_eq!(table.finish().unwrap()["rows"], serde_json::json!([[{"$integer":"3"}]]));
}
