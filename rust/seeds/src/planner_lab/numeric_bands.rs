//! Experimental numeric field properties, only used in planner-lab builds.
use crate::value::{Operand, compare_operand};
use crate::{Error, error};
use pil_codec::{
    Value,
    api::{NativeValue, Prescription},
};
use serde::Deserialize;

pub(crate) const FIRST: u8 = 232;
pub(crate) const LAST: u8 = FIRST + 15;

#[derive(Clone)]
pub(crate) struct Bands {
    pub field: u16,
    edges: [f64; 15],
}

impl Bands {
    pub(crate) fn for_import(rx: &Prescription) -> Result<Option<Self>, Error> {
        #[derive(Deserialize)]
        struct Spec {
            field: String,
            edges: [f64; 15],
        }
        let Some(raw) = std::env::var_os("TRUNK_LAB_NUMERIC_BANDS") else {
            return Ok(None);
        };
        let spec: Spec =
            serde_json::from_str(raw.to_str().ok_or_else(|| error("invalid band spec"))?)
                .map_err(|_| error("invalid numeric band specification"))?;
        let Some(field) = rx.field_ordinal(&spec.field) else {
            return Ok(None);
        };
        Self::new(
            u16::try_from(field).map_err(|_| Error::Overflow)?,
            spec.edges,
        )
        .map(Some)
    }
    fn new(field: u16, edges: [f64; 15]) -> Result<Self, Error> {
        if !edges.iter().all(|v| v.is_finite()) || edges.windows(2).any(|p| p[0] >= p[1]) {
            return Err(error("numeric shape boundaries must increase"));
        }
        Ok(Self { field, edges })
    }
    pub(crate) fn code(&self, value: f64) -> u8 {
        if value.is_nan() {
            return crate::storage::shape::NON_TEXT;
        }
        FIRST + self.edges.partition_point(|edge| *edge <= value) as u8
    }
    // Every value in a band is strictly below its upper boundary.
    pub(crate) fn first_candidate(&self, cutoff: &Operand) -> Option<u8> {
        let mut code = FIRST;
        for &edge in &self.edges {
            let order = compare_operand(NativeValue::Scalar(Value::F64(edge)), cutoff).ok()??;
            if order.is_gt() {
                break;
            }
            code += 1;
        }
        Some(code)
    }
    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.field.to_le_bytes());
        for n in self.edges {
            out.extend_from_slice(&n.to_le_bytes());
        }
    }
    pub(crate) fn decode(input: &[u8]) -> Result<(Self, &[u8]), Error> {
        let (data, tail) = input
            .split_at_checked(2 + 15 * 8)
            .ok_or_else(|| error("short band directory"))?;
        let field = u16::from_le_bytes(data[..2].try_into().unwrap());
        let edges = std::array::from_fn(|i| {
            f64::from_le_bytes(data[2 + i * 8..10 + i * 8].try_into().unwrap())
        });
        Ok((Self::new(field, edges)?, tail))
    }
}
