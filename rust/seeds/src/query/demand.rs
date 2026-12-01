//! Query-local evidence from residual text comparisons. No record values leave the scan.
use crate::{SeedDefinition, storage::BoundRow};
use pil_codec::{Scalar, Type, Value, api::NativeValue};
use std::collections::HashSet;

const STRIDE: usize = 32;
const MIN_SAMPLES: usize = 64;
const MIN_DISTINCT: usize = 33;
const MAX_TERMS: usize = 16;
fn eligible_term(term: &str) -> bool {
    !term.is_empty()
        && term.len() <= 128
        && term.chars().any(char::is_alphabetic)
        && !term.chars().any(char::is_control)
}

#[derive(Default)]
struct FieldEvidence {
    samples: usize,
    distinct: HashSet<u64>,
}

struct Candidate {
    definition: usize,
    field: usize,
    term: u64,
    evidence: FieldEvidence,
}

#[derive(Default)]
pub(super) struct Samples {
    rows: usize,
    candidates: Vec<Candidate>,
    pub terms: Vec<u64>,
    on_term: Option<Box<dyn Fn(u64) + Send + Sync>>,
}

impl Samples {
    pub fn new(on_term: Option<Box<dyn Fn(u64) + Send + Sync>>) -> Self {
        Self {
            on_term,
            ..Self::default()
        }
    }
    pub fn next_row(&mut self) -> bool {
        self.rows = self.rows.wrapping_add(1);
        // Rotate the sample position so repeating record layouts do not always
        // contribute the same position in successive blocks.
        self.rows % STRIDE == (self.rows / STRIDE) % STRIDE
    }

    pub fn observe(
        &mut self,
        def: &SeedDefinition,
        row: &BoundRow<'_>,
        field: usize,
        needle: &str,
    ) {
        if !eligible_term(needle)
            || def.enum_kinds[field].is_some()
            || !matches!(
                def.rx.definition().fields()[field].kind,
                Type::Scalar(Scalar::String | Scalar::FixedString(_))
            )
        {
            return;
        }
        #[cfg(any(feature = "registration", feature = "query-language"))]
        if def.metadata(field).is_some() {
            return;
        }
        // Read the physical cell. A value reconstructed by the state index or
        // referenced through a common-string ordinal supplies no residual evidence.
        if row.row.common_string_ordinal(field).ok() != Some(None) {
            return;
        }
        let Ok(NativeValue::Scalar(Value::String(value))) = row.row.native_value(field) else {
            return;
        };
        let term = pil_codec::text::fold(needle);
        let key = xxhash_rust::xxh3::xxh3_64(term.as_bytes());
        if self.terms.contains(&key) {
            return;
        }
        let definition = def as *const SeedDefinition as usize;
        let candidate = if let Some(i) = self
            .candidates
            .iter()
            .position(|c| c.definition == definition && c.field == field && c.term == key)
        {
            &mut self.candidates[i]
        } else {
            if self.candidates.len() == MAX_TERMS {
                return;
            }
            self.candidates.push(Candidate {
                definition,
                field,
                term: key,
                evidence: FieldEvidence::default(),
            });
            self.candidates.last_mut().unwrap()
        };
        let evidence = &mut candidate.evidence;
        evidence.samples += 1;
        if evidence.distinct.len() < MIN_DISTINCT {
            // Bound hashing work on very large text cells. Collisions undercount.
            if value.len() > 4096 {
                return;
            }
            let folded = pil_codec::text::fold(&value);
            evidence
                .distinct
                .insert(xxhash_rust::xxh3::xxh3_64(folded.as_bytes()));
        }
        if evidence.samples >= MIN_SAMPLES && evidence.distinct.len() >= MIN_DISTINCT {
            if let Some(report) = &self.on_term {
                report(key);
            }
            self.terms.push(key);
        }
    }
}
