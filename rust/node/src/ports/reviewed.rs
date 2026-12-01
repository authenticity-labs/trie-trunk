//! Validate JSON against the actual DOC layout accepted in the field editor.
use super::dataset::{History, Prepared};
use crate::Result;
use data_seeds::{
    SeedDefinition, doc,
    registration::stamp,
    statistics::{EventLayout, Statistics},
};
use serde::Deserialize;
use serde_json::Value;
use std::{fs::File, io::BufReader};
use trie_trunk_taxonomy::base::Base;

#[derive(serde::Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReviewedSchema {
    pub definition: Vec<u8>,
    pub fields: Vec<SourceField>,
}

#[derive(serde::Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceField {
    source: String,
    name: String,
    #[serde(default)]
    fields: Vec<SourceField>,
    #[serde(default)]
    decode_as: Option<doc::source::format::EmbeddedFormat>,
}

impl ReviewedSchema {
    pub(super) fn document(&self) -> Result<doc::Document> {
        let doc = doc::read(self.definition.as_slice())?;
        let root = doc
            .definitions()
            .first()
            .ok_or("Empty reviewed Definition")?;
        if root.header.rx_major == 0 {
            return Ok(stamp(doc, 1, 0)?);
        }
        Ok(doc)
    }

    pub(super) fn row(&self, value: Value) -> Result<Value> {
        fn project(value: Value, fields: &[SourceField]) -> Result<Value> {
            match value {
                Value::Object(mut input) => {
                    let mut output = serde_json::Map::new();
                    for field in fields {
                        if let Some(mut cell) = input.remove(&field.source) {
                            if let Some(format) = field.decode_as {
                                doc::source::format::EmbeddedField::Format(format).apply(&mut cell)
                                    .map_err(|e| format!("{}: {e}", field.source))?;
                            }
                            if !field.fields.is_empty() {
                                cell = project(cell, &field.fields)?;
                            }
                            if output.insert(field.name.clone(), cell).is_some() {
                                return Err("Duplicate reviewed field name".into());
                            }
                        }
                    }
                    Ok(Value::Object(output))
                }
                Value::Array(items) => Ok(Value::Array(
                    items
                        .into_iter()
                        .map(|v| project(v, fields))
                        .collect::<Result<_>>()?,
                )),
                Value::Null => Ok(Value::Null),
                _ => Err("Expected a record at the reviewed source path".into()),
            }
        }
        project(value, &self.fields)
    }

    pub(super) fn events(&self, file: File, history: &mut History) -> Result<Prepared> {
        let doc = self.document()?;
        let fields = &doc.definitions()[0].fields;
        if !matches!(Base::read(fields)?, Some(Base::Event | Base::Log)) {
            return Err("Expected a reviewed event or log Definition".into());
        }
        let id = fields
            .iter()
            .find(|f| {
                f.annotations
                    .iter()
                    .any(|a| matches!(a.as_str(), "@event" | "@log"))
            })
            .ok_or("Missing event identity")?;
        let clock = fields
            .iter()
            .find(|f| {
                f.annotations
                    .iter()
                    .any(|a| matches!(a.as_str(), "@time" | "@time(ms)"))
            })
            .ok_or("Expected a millisecond event timestamp")?;
        let definition = SeedDefinition::prescribe(&doc)?;
        let layout = EventLayout::new(&definition)?;
        let mut stats = Statistics::default();
        let rx = definition.prescription();
        let mut decoder = rx.decoder();
        let mut entropy = BufReader::new(File::open("/dev/urandom")?);
        for raw in serde_json::Deserializer::from_reader(BufReader::new(file)).into_iter::<Value>()
        {
            let row = self.row(raw?).map_err(|e| format!("Record {}: {e}", history.count + 1))?;
            let time = match &row[&clock.name] {
                Value::String(text) => {
                    let ns = data_seeds::cast::timestamp(text, &Default::default())?;
                    if ns % 1_000_000 != 0 {
                        return Err("Expected exact milliseconds".into());
                    }
                    u64::try_from(ns / 1_000_000)?
                }
                v => v
                    .as_u64()
                    .ok_or("Expected a source timestamp for the event")?,
            };
            if time >= 1 << 48 {
                return Err("Event time exceeds UUIDv7 range".into());
            }
            let suffix = super::event_suffix(row.get(&id.name), time, &mut entropy)?;
            let mut record = rx.dispense();
            for (index, field) in fields.iter().enumerate() {
                if field.name == id.name {
                    record.set_byte_string(index, &suffix)?;
                } else if field.name == clock.name {
                    record.set_uint(index, time)?;
                } else if let Some(value) = row.get(&field.name) {
                    record.set_native(index, Some(rx.json_field_value(index, value)?))?;
                }
            }
            record.cap()?;
            let bytes = record.bytes()?;
            layout.observe(&mut stats, &decoder.read(&bytes)?)?;
            history.record(time, &bytes)?;
        }
        Ok(Prepared {
            rx: doc.bytes()?.to_vec(),
            profile: layout.finish(stats),
        })
    }
}
