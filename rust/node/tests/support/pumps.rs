use super::{DatasetMapping, Destination, Node, Result};
use data_seeds::{Field, doc};

pub(super) const OPEN: &str = "valve fully open for delivery";
pub(super) const CLOSED: &str = "valve closed for maintenance";

pub(super) fn pump_definition() -> Result<data_seeds::Document> {
    let position = || Field::new("position").r#type("tstr");
    let document = doc::new("pump")
        .field(
            Field::new("serial")
                .r#type("bytes")
                .size(16)
                .annotation("@object"),
        )
        .field(Field::new("site").r#type("tstr"))
        .field(Field::new("inlet").record([
            position(),
            Field::new("detail").record([Field::new("code").r#type("tstr")]),
            Field::new("serial_number").r#type("tstr"),
            Field::new("comment").r#type("tstr"),
        ]))
        .field(Field::new("outlet").object("valve"))
        .field(Field::new("inlet.position").r#type("tstr"))
        .definition("valve")
        .field(position())
        .select(0)
        .sign()?;
    Ok(document)
}

pub(super) fn sampled_pumps(root: &std::path::Path) -> Result<(Node, u16)> {
    let node = Node::install(root, "Published child states")?;
    let document = pump_definition()?;
    let sample = (0..512u128)
        .map(|i| {
            let position = if i % 4 == 0 { OPEN } else { CLOSED };
            serde_json::json!({
                "serial": uuid::Uuid::from_u128(i + 1).to_string(),
                "site": if i % 2 == 0 { "east" } else { "west" },
                "inlet": {"position":position}, "outlet":{"position":position}
            })
            .to_string()
        })
        .collect::<Vec<_>>()
        .join("\n");
    let mapping: DatasetMapping = serde_json::from_value(serde_json::json!({
        "object_key":"serial", "id_field":"serial", "use_ingestion_time":true,
        "reviewed":{"definition":document.bytes()?,"fields":
            (["serial","site","inlet","outlet"].map(|name| serde_json::json!({"name":name,"source":name})))}
    }))?;
    let token = node.upload(
        Destination {
            cache: "demo".into(),
            service: "lab".into(),
            resource: "pumps".into(),
            resource_type: "pump".into(),
            file: "pump.rx".into(),
        },
        mapping,
        sample.len() as u64,
    )?;
    node.append(&token, 0, sample.as_bytes())?;
    let branch = node.sample(&token)?["branch"].as_u64().unwrap() as u16;
    Ok((node, branch))
}
