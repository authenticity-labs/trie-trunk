//! Author registered RX files with DOC from the existing provider catalog.
use data_seeds::{Field, doc, ports::model::generated_summaries, seed::log::canonical_field};
use serde_json::Value;
use std::{error::Error, fs, path::Path};

fn text<'a>(v: &'a Value, key: &str) -> Result<&'a str, Box<dyn Error>> {
    v[key]
        .as_str()
        .ok_or_else(|| format!("Missing {key} in {v}").into())
}

fn field(name: &str, ty: &Value) -> Result<Field, Box<dyn Error>> {
    let f = Field::new(name);
    Ok(match name {
        "id" => f.r#type("bytes").size(10).annotation("@log"),
        "time" => f.r#type("uint").size(6).annotation("@time"),
        "duration" => f
            .r#type("uint")
            .size(8)
            .annotation("@duration")
            .annotation("@unit(us)")
            .annotation("#summ(numeric)"),
        _ => match text(ty, "type")? {
            "text" => f.r#type("tstr"),
            "any" => f.r#type("any"),
            "uint" => f.r#type("uint"),
            "choice" => {
                let alternatives = ty["choices"]
                    .as_array()
                    .ok_or("Missing choice alternatives")?
                    .iter()
                    .map(|v| {
                        Ok(match text(v, "type")? {
                            "text" => doc::Type::new("tstr"),
                            "uint" => doc::Type::new("uint").size(8),
                            "bytes" => doc::Type::new("bytes"),
                            other => return Err(format!("Unsupported alternative {other}").into()),
                        })
                    })
                    .collect::<Result<Vec<_>, Box<dyn Error>>>()?;
                f.choice(alternatives)
            }
            "size" if ty["min"] == ty["max"] && ty["value"]["type"] == "bytes" => f
                .r#type("bytes")
                .size(ty["max"].as_u64().ok_or("Invalid byte width")?.try_into()?),
            "integer" => {
                let lo = ty["min"].as_i64().ok_or("Invalid minimum")?;
                let hi = ty["max"].as_u64().ok_or("Invalid maximum")?;
                let (kind, width) = if lo < 0 {
                    let width = (1..=16)
                        .find(|bytes| {
                            let bits = bytes * 8 - 1;
                            i128::from(lo) >= (i128::MIN >> (127 - bits))
                                && i128::from(hi) <= (i128::MAX >> (127 - bits))
                        })
                        .ok_or("Invalid signed integer range")?;
                    ("int", width)
                } else {
                    ("uint", (64 - hi.leading_zeros()).div_ceil(8).max(1) as u16)
                };
                f.r#type(kind)
                    .size(width)
                    .annotation(format!("@range({lo},{hi})"))
            }
            _ => return Err(format!("Unsupported field {name}: {ty}").into()),
        },
    })
}

fn main() -> Result<(), Box<dyn Error>> {
    let mut args = std::env::args().skip(1);
    let out = args
        .next()
        .ok_or("Expected output directory and optional catalog profile")?;
    let selected = args.next();
    let sources = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../definitions/logs");
    let load = |name: &str| -> Result<Value, Box<dyn Error>> {
        Ok(serde_json::from_slice(&fs::read(sources.join(name))?)?)
    };
    let catalog = load("catalog.json")?;
    let mappings = load("synonyms.json")?;
    fs::create_dir_all(&out)?;
    for entry in catalog["definitions"].as_array().ok_or("Missing catalog")? {
        if entry["provider"] != "trietrunk" {
            continue;
        }
        let stem = text(entry, "name")?;
        let prefix = stem
            .strip_suffix("_trietrunk")
            .ok_or("Invalid canonical profile")?;
        let kind = prefix.strip_prefix("log-").unwrap_or("log");
        if selected.as_deref().is_some_and(|s| s != kind) {
            continue;
        }
        let src = load(&format!("{stem}.cddl.json"))?;
        let rules = mappings
            .as_array()
            .ok_or("Invalid provider mapping catalog")?
            .iter()
            .find(|r| r["source"] == format!("{prefix}_opentelemetry"))
            .ok_or("Missing OTel mapping")?["fields"]
            .as_array()
            .ok_or("Invalid provider mapping catalog")?;
        let mut d = doc::new(kind).version(1, 0);
        if kind != "log" {
            d = d.namespace("log");
        }
        for f in src["types"][stem]["fields"]
            .as_array()
            .ok_or("Missing fields")?
        {
            let original = text(f, "name")?;
            let name = canonical_field(original);
            let mut member = field(name, &f["value"])?;
            if f["optional"] == false && name != "time" {
                member = member.annotation("@required");
            }
            if let Some(rule) = rules
                .iter()
                .find(|r| r["to"] == original && r["cast"] != "metadata_label")
            {
                let alias = rule["from"]
                    .as_array()
                    .and_then(|p| p.last())
                    .and_then(Value::as_str)
                    .ok_or("Missing alias")?;
                member = member.annotation(format!("@otel({alias})"));
            }
            d = d.field(member);
        }
        d = d.field(
            Field::new("leaf_id")
                .r#type("uint")
                .size(2)
                .annotation("@leaf"),
        );
        if kind == "http" {
            d = d
                .field(
                    Field::new("level_text")
                        .r#type("tstr")
                        .annotation("@otel(SeverityText)"),
                )
                .field(
                    Field::new("observed_time")
                        .r#type("uint")
                        .size(6)
                        .annotation("@unit(ms)")
                        .annotation("@otel(ObservedTimestamp)"),
                );
        }
        d = d.field(
            Field::new("attributes")
                .array("any")
                .annotation("@fields")
                .annotation("@otel(Attributes)"),
        );
        generated_summaries(d)?
            .write(Path::new(&out).join(format!("{}.rx", prefix.replace('-', "."))))?;
    }
    if selected.as_deref().is_none_or(|name| name == "query") {
        query_definition()?.write(Path::new(&out).join("log.query.rx"))?;
    }
    Ok(())
}
fn query_definition() -> Result<data_seeds::Document, data_seeds::Error> {
    let checkpoint = doc::new("checkpoint")
        .field(Field::new("name").r#type("tstr"))
        .field(Field::new("start").r#type("float").size(8))
        .field(Field::new("duration").r#type("float").size(8))
        .sign()?;
    let mut d = doc::new("query")
        .compound(checkpoint.bytes()?)
        .namespace("log")
        .field(
            Field::new("time")
                .r#type("uint")
                .size(6)
                .annotation("@time")
                .annotation("@otel(Timestamp)"),
        )
        .field(Field::new("id").r#type("bytes").size(10).annotation("@log"))
        .field(
            Field::new("level")
                .r#type("uint")
                .size(1)
                .annotation("@otel(SeverityNumber)"),
        );
    for name in [
        "operation",
        "source",
        "query",
        "status",
        "error",
        "user_agent",
    ] {
        d = d.field(Field::new(name).r#type("tstr"));
    }
    for name in ["from", "to"] {
        d = d.field(
            Field::new(name)
                .r#type("uint")
                .size(6)
                .annotation("@timestamp(ms)"),
        );
    }
    d = d.field(
        Field::new("rows")
            .r#type("uint")
            .size(4)
            .annotation("#summ(numeric)"),
    );
    d = d
        .field(
            Field::new("duration")
                .r#type("float")
                .size(8)
                .annotation("@duration")
                .annotation("@unit(us)")
                .annotation("#summ(numeric)"),
        )
        .field(
            Field::new("checkpoints")
                .array_object("checkpoint")
                .annotation("@unit(us)")
                .annotation("@checkpoints"),
        )
        .field(
            Field::new("attributes")
                .array("any")
                .annotation("@fields")
                .annotation("@otel(Attributes)"),
        );
    data_seeds::registration::stamp(generated_summaries(d)?, 1, 0)
}
