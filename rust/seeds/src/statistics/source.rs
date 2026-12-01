use super::{Field, Profile, Statistics, VALUE_BYTES, text_literal};
use crate::{
    Error,
    ports::{
        format::{Cell, Event},
        import::Mapping,
    },
};
fn literal(cell: &Cell) -> Result<Option<String>, Error> {
    Ok(match cell {
        Cell::Json(raw) if raw.get().starts_with('"') && raw.get().len() <= 6 * VALUE_BYTES + 2 => {
            text_literal(&cell.text()?)
        }
        Cell::Json(raw)
            if raw.get().len() <= VALUE_BYTES && !raw.get().starts_with(['{', '[', '"']) =>
        {
            Some(raw.get().to_owned())
        }
        Cell::Text(s) => text_literal(s),
        _ => None,
    })
}
impl Statistics {
    pub fn observe(&mut self, row: &Event) -> Result<(), Error> {
        let mut candidates = Vec::new();
        for (name, cell) in &row.fields {
            if matches!(cell, Cell::Text(_)) || matches!(cell,Cell::Json(raw) if raw.get().starts_with('"')) {
                self.observe_text_shape(name, &cell.text()?);
            }
            self.observe_cell(name, cell.is_null(), literal(cell)?, &mut candidates);
        }
        self.end_record(candidates);
        Ok(())
    }
    pub fn observe_mapped(&mut self, row: &Event, mapping: &Mapping) -> Result<(), Error> {
        let mut candidates = Vec::new();
        for f in mapping
            .fields
            .iter()
            .filter(|f| !f.exclude)
        {
            let Some(cell) = row.fields.get(f.source()) else {
                continue;
            };
            if f.kind=="tstr" && !cell.is_null() {self.observe_text_shape(&f.name,&cell.text()?);}
            let raw = if f.numeric_array.is_some() { None } else { literal(cell)? };
            let value = match (raw, f.kind.as_str()) {
                (Some(raw), "uint" | "int" | "bool" | "tstr") => Field {
                    name: &f.name,
                    kind: &f.kind,
                    categorical: !f.values.is_empty(),
                }
                .value(&raw)
                .map(|(key, _)| key),
                (Some(_), "float") if !cell.is_null() => {
                    cell.text()?.parse::<f64>().ok().map(|v| v.to_string())
                }
                (other, _) => other,
            };
            self.observe_cell(&f.name, cell.is_null(), value, &mut candidates);
        }
        self.end_record(candidates);
        Ok(())
    }
    pub fn for_candidate(self, source: &crate::doc::source::Candidate) -> Option<Profile> {
        (source.complete && source.records > 0 && source.failures.is_empty()).then(|| {
            self.finish(
                source
                    .fields
                    .iter()
                    .map(|f| Field {
                        name: &f.name,
                        kind: if source.time.iter().any(|t| t.field == f.name) { "indexed" } else { &f.kind },
                        categorical: !f.enum_values.is_empty(),
                    }),
            )
        })
    }
    pub fn for_mapping(self, mapping: &Mapping) -> Profile {
        self.finish(
            mapping
                .fields
                .iter()
                .filter(|field| !field.exclude)
                .map(|field| Field {
                    name: &field.name,
                    kind: if field.source() == mapping.time_field { "indexed" } else { &field.kind },
                    categorical: !field.values.is_empty(),
                }),
        )
    }
}
