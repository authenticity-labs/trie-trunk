//! Apply the registered predicate and projection program to a current object.
use super::*;

pub struct ObjectProjection {
    definition: Arc<crate::SeedDefinition>,
    program: Arc<Program>,
}

impl Query {
    pub fn on_objects(
        &self,
        definition: Arc<crate::SeedDefinition>,
    ) -> Result<ObjectProjection, Error> {
        let program = definition.plans.get(&definition, self)?;
        Ok(ObjectProjection {
            definition,
            program,
        })
    }
}

impl ObjectProjection {
    pub(crate) fn definition(&self) -> &Arc<crate::SeedDefinition> { &self.definition }
    pub(crate) fn matches_expression(&self, object: &Object, expr: &Expression) -> Result<bool, Error> {
        Ok(expr.evaluate(&ObjectRow { rx: self.definition.prescription(), object })? == Some(true))
    }

    pub fn select(&self, object: &Object) -> Result<Option<Vec<Cell>>, Error> {
        let row = ObjectRow {
            rx: self.definition.prescription(),
            object,
        };
        if self.program.predicate.evaluate(&row)? != Some(true) {
            return Ok(None);
        }
        let cells = self
            .program
            .projection
            .iter()
            .enumerate()
            .map(|(i, (_, access))| {
                let Some(access) = access else {
                    return Ok(Cell::Absent);
                };
                let Some(value) = row.get(access.ordinal) else {
                    return Ok(Cell::Absent);
                };
                let value = access.value(NativeValue::Composite(value.clone()));
                let value = match self.program.casts.get(i).and_then(Option::as_ref) {
                    Some(cast) => cast.value(value)?,
                    None => value,
                };
                value::own(value)
            })
            .collect::<Result<_, _>>()?;
        Ok(Some(cells))
    }
    pub fn object(&self, row: &Object) -> Result<Option<Object>, Error> {
        Ok(self.select(row)?.map(|cells| {
            self.program
                .projection
                .iter()
                .zip(cells)
                .filter_map(|((name, _), v)| match v {
                    Cell::Absent => None,
                    Cell::Value(v) => Some((name.clone(), v)),
                })
                .collect()
        }))
    }
}
