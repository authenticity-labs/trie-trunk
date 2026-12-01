//! Distinct input sets shared by aggregates on the same field and filter.
use super::{Acc, Aggregate, Json, Num, Retained, Selection, filter::AggregateFilters, result};
use std::collections::HashMap;

#[derive(Hash, PartialEq, Eq)]
pub(super) enum DistinctKey {
    Number(crate::comparison::NumberKey),
    Value(String),
}

// A numeric writer can also answer COUNT from its set. A count-only writer
// never computes a sum (and cannot introduce an unrelated overflow).
pub(super) fn accumulator_slots(columns: &[Selection], filters: &AggregateFilters) -> Vec<usize> {
    let mut owners = HashMap::new();
    for (i, column) in columns.iter().enumerate() {
        if matches!(
            column.function,
            Some(Aggregate::SumDistinct | Aggregate::AvgDistinct)
        ) {
            owners.entry((&column.field, filters.slot(i))).or_insert(i);
        }
    }
    columns
        .iter()
        .enumerate()
        .map(|(i, column)| {
            if column.function.is_some_and(Aggregate::tracks_distinct) {
                *owners.entry((&column.field, filters.slot(i))).or_insert(i)
            } else {
                i
            }
        })
        .collect()
}

impl Acc {
    pub(super) fn include(
        &mut self,
        function: Aggregate,
        value: &Json,
        memory: &mut Retained,
    ) -> Result<(), String> {
        if value.is_null() {
            return Ok(());
        }
        if function != Aggregate::CountDistinct
            || value.is_number()
            || value.get("$integer").is_some()
        {
            return self.include_number(function, Num::read(value)?, memory);
        }
        self.insert_distinct(DistinctKey::Value(result::distinct_key(value)), memory)?;
        Ok(())
    }

    pub(super) fn include_number(
        &mut self,
        function: Aggregate,
        number: Num,
        memory: &mut Retained,
    ) -> Result<(), String> {
        use crate::comparison::NumberKey;
        let key = match number {
            Num::Int(n) => NumberKey::Integer(n < 0, n.unsigned_abs()),
            Num::Uint(n) => NumberKey::Integer(false, n),
            Num::Float(n) => NumberKey::float(n),
        };
        if self.insert_distinct(DistinctKey::Number(key), memory)?
            && function != Aggregate::CountDistinct
        {
            self.merge(1, None, None, Some(number))?;
        }
        Ok(())
    }

    fn insert_distinct(&mut self, key: DistinctKey, memory: &mut Retained) -> Result<bool, String> {
        let values = self.distinct.get_or_insert_with(Default::default);
        if values.contains(&key) {
            return Ok(false);
        }
        let bytes = match &key {
            DistinctKey::Value(s) => s.capacity(),
            DistinctKey::Number(_) => 0,
        };
        memory.charge(64 + bytes)?;
        values.insert(key);
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distinct_numeric_keys_preserve_wide_integers_and_coalesce_equal_floats() {
        let a = 1i128 << 53;
        let mut acc = Acc::default();
        let mut memory = Retained::default();
        for v in [
            Num::Int(a),
            Num::Uint(a as u128),
            Num::Float(a as f64),
            Num::Int(a + 1),
            Num::Float(-0.0),
            Num::Int(0),
            Num::Float(-1.5),
            Num::Float(-1.5),
        ] {
            acc.include_number(Aggregate::CountDistinct, v, &mut memory)
                .unwrap();
        }
        assert_eq!(acc.distinct.as_ref().unwrap().len(), 4);
        for v in [u128::MAX, u128::MAX - 1] {
            acc.include_number(Aggregate::CountDistinct, Num::Uint(v), &mut memory)
                .unwrap();
        }
        assert!(acc.sum.is_none());
        assert_eq!(acc.distinct.as_ref().unwrap().len(), 6);
    }
}
