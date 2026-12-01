use super::{Field, StateTrie, Statistics, text_literal};
use crate::{Cell, Error, IndexFields, SeedDefinition, doc, value};
use pil_codec::api::{NativeValue, PillView};

pub struct Layout(Vec<(usize, String, &'static str, bool)>);

impl Layout {
    pub fn new(def: &SeedDefinition) -> Result<Self, Error> {
        let doc = doc::read(def.rx.bytes())?;
        let member = doc.member(&def.namespace, &def.name, def.version.0, def.version.1)?;
        let index = IndexFields::from_definition(def)?;
        let mut fields = Vec::new();
        for (i, f) in doc.definitions()[member].fields.iter().enumerate() {
            let reserved = index.contains(i) || def.annotations[i].iter().any(|tag| {
                matches!(tag.as_str(), "@event" | "@object" | "@log" | "@record" | "@revision")
            });
            let (kind, categorical) = if reserved {
                ("indexed", false)
            } else {
                crate::registration::revision::paths::scalar(f).unwrap_or(("other", false))
            };
            fields.push((i, f.name.clone(), kind, categorical));
        }
        Ok(Self(fields))
    }

    pub fn observe(&self, stats: &mut Statistics, row: &PillView<'_>) -> Result<(), Error> {
        let mut candidates = Vec::new();
        for (i, name, _, _) in &self.0 {
            let native = row.native_value(*i)?;
            if let NativeValue::Scalar(pil_codec::Value::String(s)) = &native {
                stats.observe_text_shape(name,s);
                stats.observe_cell(name, false, text_literal(s), &mut candidates);
                continue;
            }
            let Cell::Value(v) = value::own(native)? else {
                continue;
            };
            let literal = super::object::literal(&v);
            stats.observe_cell(name, v.is_null(), literal, &mut candidates);
        }
        stats.end_record(candidates);
        Ok(())
    }

    fn fields(&self) -> impl Iterator<Item = Field<'_>> {
        self.0.iter().map(|(_, name, kind, categorical)| Field {
            name,
            kind,
            categorical: *categorical,
        })
    }

    pub fn finish(&self, stats: Statistics) -> super::Profile {
        stats.finish(self.fields())
    }

    pub fn plan(&self, stats: &Statistics) -> StateTrie {
        stats.placement(&self.fields().collect::<Vec<_>>()).0
    }
}
