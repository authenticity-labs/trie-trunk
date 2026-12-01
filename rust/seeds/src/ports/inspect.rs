//! Seed policy extends the generic DOC sample without duplicating extraction.
use crate::{Error, doc};
pub use doc::source::{CandidateField, Choice, Limits, Range, Record, TimeSource, uuid_time};
use serde::Serialize;
use std::io::BufRead;
#[derive(Serialize, Debug)]
pub struct Candidate {
    #[serde(flatten)]
    source: doc::source::Candidate,
    pub statistics: Option<crate::statistics::Profile>,
    pub annotations: Vec<super::editor::Annotation>,
}
impl std::ops::Deref for Candidate {
    type Target = doc::source::Candidate;
    fn deref(&self) -> &Self::Target {
        &self.source
    }
}
/// Full Definition profiling uses the field capacity of the DOC inspector.
pub fn profile_limits() -> Limits {
    Limits { fields: 4096, ..Limits::default() }
}

impl Candidate {
    fn extend(mut source: doc::source::Candidate, statistics: crate::statistics::Statistics) -> Self {
        let statistics = statistics.for_candidate(&source);
        // This import mapping stores JSON objects as dynamic PIL values until it
        // can carry referenced RX members and map key/value descriptors.
        for field in &mut source.fields {
            if matches!(field.kind.as_str(), "object" | "map") {
                field.kind = "any".into();
            }
        }
        if source.time.is_empty() {
            source.warnings.push(
                "Map an event timestamp before import; import time is not a substitute.".into(),
            );
        }
        Self {
            statistics,
            source,
            annotations: super::editor::catalog(),
        }
    }
    pub fn read(source: impl BufRead, limits: Limits) -> Result<Self, Error> {
        let candidate = Self::sample(source, limits, None)?;
        if let Some(failure) = candidate.failures.first() {
            return Err(crate::error(&failure.message));
        }
        if candidate.records == 0 {
            return Err(crate::error("No complete records in sample"));
        }
        Ok(candidate)
    }
    pub fn sample(source: impl BufRead, limits: Limits, size: Option<u64>) -> Result<Self, Error> {
        Self::sample_with(source, limits, size, None)
    }
    /// Profile every record through EOF before producing Definition statistics.
    pub fn sample_with(
        source: impl BufRead,
        limits: Limits,
        size: Option<u64>,
        profile: Option<super::format::Profile>,
    ) -> Result<Self, Error> {
        let mut statistics = crate::statistics::Statistics::default();
        let candidate =
            doc::source::Candidate::sample_observing(source, limits, size, profile, |row| {
                statistics.observe(row)
            })?;
        if !candidate.complete && candidate.failures.is_empty() {
            return Err(crate::error("Definition profiling requires the entire supplied dataset"));
        }
        Ok(Self::extend(candidate, statistics))
    }
}
