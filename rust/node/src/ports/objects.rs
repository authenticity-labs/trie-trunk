//! Complete source snapshots use DOC's nested Definition and the registered Revision<T> layout.
use super::dataset::{History, Prepared};
use crate::{Destination, Result};
use data_seeds::{
    SeedDefinition, TIME_HOUR_MS,
    doc::source::Candidate,
    registration::{Trunk, stamp},
    statistics::object::{ObjectDepth, ObjectStatistics},
};
use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashSet},
    fs::File,
    io::{BufReader, Seek, SeekFrom},
};
use trie_trunk_taxonomy::base::Base;
use uuid::Uuid;

#[derive(serde::Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectOptions {
    object_key: String,
    reviewed: Option<super::reviewed::ReviewedSchema>,
    // With a namespace, derive a UUID from the source key. Otherwise require a source UUID.
    namespace: Option<String>,
    #[serde(default = "identity")]
    id_field: String,
    revision_field: Option<String>,
    event_id_field: Option<String>,
    #[serde(default)]
    variable_text: bool,
    #[serde(default)]
    widths: BTreeMap<String, u16>,
    #[serde(default)]
    reject_enums: Vec<String>,
    #[serde(default)]
    pub(super) format: data_seeds::ports::format::Profile,
    timestamp_ms: Option<String>,
    first_time_ms: Option<u64>,
    #[serde(default)]
    use_ingestion_time: bool,
    records_per_hour: Option<u64>,
}
fn identity() -> String {
    "id".into()
}

#[derive(Deserialize)]
#[serde(untagged)]
enum SnapshotClock {
    Snapshot {
        at: u64,
    },
    Source {
        timestamp_ms: String,
    },
    Assigned {
        first_time_ms: u64,
        records_per_hour: u64,
    },
}
impl SnapshotClock {
    fn time(&self, row: &Value, ordinal: u64) -> Result<u64> {
        match self {
            Self::Snapshot { at } => Ok(*at),
            Self::Source { timestamp_ms } => row[timestamp_ms]
                .as_u64()
                .ok_or_else(|| "Missing snapshot timestamp in milliseconds".into()),
            Self::Assigned {
                first_time_ms,
                records_per_hour,
            } => {
                if !(1..=TIME_HOUR_MS).contains(records_per_hour) {
                    return Err("Invalid snapshot records_per_hour".into());
                }
                let delta = (ordinal / records_per_hour)
                    .checked_mul(TIME_HOUR_MS)
                    .and_then(|hour| hour.checked_add(ordinal % records_per_hour))
                    .ok_or("Snapshot timestamp overflow")?;
                Ok(first_time_ms
                    .checked_add(delta)
                    .ok_or("Snapshot timestamp overflow")?)
            }
        }
    }
}
impl ObjectOptions {
    fn uuid(&self, row: &Value) -> Result<Uuid> {
        let key = &row[&self.object_key];
        if let Some(namespace) = &self.namespace {
            let mut hash = Sha256::new();
            hash.update(namespace.as_bytes());
            hash.update([0]);
            if let Some(n) = key.as_u64() {
                hash.update(n.to_be_bytes());
            } else if let Some(s) = key.as_str() {
                hash.update([0xff]);
                hash.update(s.as_bytes());
            } else {
                return Err("Expected a string or unsigned integer object key".into());
            }
            let mut bytes: [u8; 16] = hash.finalize()[..16].try_into()?;
            bytes[6] = (bytes[6] & 15) | 0x80;
            bytes[8] = (bytes[8] & 63) | 0x80;
            Ok(Uuid::from_bytes(bytes))
        } else {
            Ok(Uuid::parse_str(
                key.as_str().ok_or("Expected a source UUID")?,
            )?)
        }
    }
    fn revision(&self, row: &Value) -> Result<u32> {
        let Some(field) = &self.revision_field else {
            return Ok(1);
        };
        let revision = u32::try_from(row[field].as_u64().ok_or("Missing revision ID")?)?;
        if revision == 0 {
            return Err("Revision zero is reserved".into());
        }
        Ok(revision)
    }

    fn projected_row(&self, row: Value) -> Result<Value> {
        match &self.reviewed {
            Some(review) => review.row(row),
            None => Ok(row),
        }
    }

    /// The importer may receive revisions out of order. Sort addresses only and
    /// keep one object's state while measuring contiguous revisions. The sealing
    /// pass still receives the original changes with their original presence masks.
    fn observe_revisions(&self, file: &mut File, stats: &mut ObjectStatistics) -> Result<()> {
        let mut reader = BufReader::new(file);
        let mut input = serde_json::Deserializer::from_reader(&mut reader).into_iter::<Value>();
        let mut order = Vec::new();
        loop {
            let offset = input.byte_offset() as u64;
            let Some(row) = input.next() else { break };
            let row = row?;
            order.push((self.uuid(&row)?, self.revision(&row)?, offset));
        }
        order.sort_unstable();
        let mut previous = None;
        let mut state = Value::Object(Default::default());
        for (uuid, revision, offset) in order {
            if previous != Some((uuid, revision - 1)) {
                state.as_object_mut().unwrap().clear();
            }
            reader.seek(SeekFrom::Start(offset))?;
            let mut decoder = serde_json::Deserializer::from_reader(&mut reader);
            let row = self.projected_row(Value::deserialize(&mut decoder)?)?;
            let Value::Object(fields) = row else {
                return Err("Expected a revision object".into());
            };
            state.as_object_mut().unwrap().extend(fields);
            stats.observe(&pil_codec::json_view::native_json(&state)?)?;
            previous = Some((uuid, revision));
        }
        Ok(())
    }

    pub(super) fn prepare(
        &self,
        registry: &trie_trunk_taxonomy::Trunk,
        destination: &Destination,
        candidate: &mut Candidate,
        mut file: File,
        history: &mut History,
    ) -> Result<Prepared> {
        let clock = match (
            &self.timestamp_ms,
            self.first_time_ms,
            self.records_per_hour,
            self.use_ingestion_time,
        ) {
            (Some(field), None, None, false) => SnapshotClock::Source {
                timestamp_ms: field.clone(),
            },
            (None, Some(first_time_ms), Some(records_per_hour), false) => SnapshotClock::Assigned {
                first_time_ms,
                records_per_hour,
            },
            (None, None, None, true) => SnapshotClock::Snapshot { at: history.clock },
            _ => return Err("Choose a source timestamp_ms or an explicit snapshot clock".into()),
        };
        if self.id_field.is_empty()
            || (self.id_field != self.object_key || self.namespace.is_some())
                && candidate.fields.iter().any(|f| f.name == self.id_field)
        {
            return Err("The object identity would overwrite a source field".into());
        }
        let is_metadata = |name: &str| {
            self.revision_field.as_deref() == Some(name)
                || self.event_id_field.as_deref() == Some(name)
                || matches!(&clock,SnapshotClock::Source {timestamp_ms} if timestamp_ms == name)
        };
        if is_metadata(&self.id_field) || is_metadata(&self.object_key) {
            return Err("Identity and revision metadata must use distinct fields".into());
        }
        let sparse_revisions = self.revision_field.is_some()
            && candidate
                .fields
                .iter()
                .any(|field| !is_metadata(&field.name) && field.present < candidate.records);
        let rx = if let Some(review) = &self.reviewed {
            if !self.widths.is_empty() || !self.reject_enums.is_empty() || self.variable_text {
                return Err("Set field overrides in the reviewed Definition".into());
            }
            let doc = review.document()?;
            if Base::read(&doc.definitions()[0].fields)? != Some(Base::Object)
                || !doc.definitions()[0].fields.iter().any(|f| {
                    f.name == self.id_field && f.annotations.iter().any(|a| a == "@object")
                })
            {
                return Err("Reviewed object identity differs from its mapping".into());
            }
            doc.bytes()?.to_vec()
        } else {
            self.infer(candidate, destination, is_metadata)?
        };
        let mut stats = ObjectStatistics::new(SeedDefinition::read(&rx)?, ObjectDepth::OneChild);
        if sparse_revisions {
            self.observe_revisions(&mut file, &mut stats)?;
        } else {
            for row in
                serde_json::Deserializer::from_reader(BufReader::new(&file)).into_iter::<Value>()
            {
                stats.observe(&pil_codec::json_view::native_json(
                    &self.projected_row(row?)?,
                )?)?;
            }
        }
        let profile = stats.finish();
        // Activate the actual prospective branch in memory. Only the caller publishes it,
        // after all revisions validate and the registry snapshot is still current.
        let mut request = destination.request();
        request.set_sample(&profile)?;
        let prepared = request.prepare(registry, &rx, &[], &[])?;
        let mut trie = Trunk::open(prepared.trie.bytes().to_vec())?;
        trie.prescribe_file(&destination.file, &rx)?;
        let branch = prepared.branch;
        let scope = trie.trie().branches().select([branch]).pods()?;
        let binding = scope.definition(branch)?;
        let object_field = binding.prescription().field_ordinal("object").ok_or("Missing bound object field")?;
        let mut ids = HashSet::new();
        let mut random = BufReader::new(File::open("/dev/urandom")?);
        file.rewind()?;
        for row in serde_json::Deserializer::from_reader(BufReader::new(file)).into_iter::<Value>()
        {
            let row = row?;
            let id = self.uuid(&row)?;
            let revision = self.revision(&row)?;
            if !ids.insert((id, revision)) {
                return Err(
                    format!("Duplicate object revision at record {}", history.count + 1).into(),
                );
            }
            let time = clock.time(&row, history.count)?;
            let event_id = self
                .event_id_field
                .as_ref()
                .map(|field| row.get(field).ok_or("Missing mapped revision event ID"))
                .transpose()?;
            let entropy = super::event_suffix(event_id, time, &mut random)?;
            let projected = self.projected_row(row)?;
            let mut object = binding.prescription().json_field_value(object_field, &projected)?
                .into_map()
                .map_err(|_| "Expected an object record")?;
            object.retain(|(name, _)| {
                name.as_text()
                    .is_some_and(|name| name != self.id_field && !is_metadata(name))
            });
            object.push((
                self.id_field.as_str().into(),
                ciborium::Value::Bytes(id.as_bytes().to_vec()),
            ));
            let mut pill = binding.prescription().dispense();
            pill.set_uint("time", time)?
                .set_uint("revision_id", u64::from(revision))?
                .set_byte_string("event_id", &entropy)?
                .set_object("object", object)?
                .cap()?;
            history.record(time, &pill.bytes()?)?;
        }
        if history.count != candidate.records as u64 {
            return Err("Record count differs from DOC assessment".into());
        }
        Ok(Prepared { rx, profile })
    }
    fn infer(
        &self,
        candidate: &mut Candidate,
        destination: &Destination,
        is_metadata: impl Fn(&str) -> bool,
    ) -> Result<Vec<u8>> {
        candidate.fields.retain(|f| !is_metadata(&f.name));
        fn reject(fields: &mut [data_seeds::doc::source::CandidateField], path: &[&str]) -> bool {
            let Some(field) = fields.iter_mut().find(|f| f.name == path[0]) else {
                return false;
            };
            if path.len() == 1 {
                field.enum_values.clear();
                return true;
            }
            if let Some(child) = field.element.as_deref_mut() {
                reject(&mut child.members, &path[1..])
            } else {
                reject(&mut field.members, &path[1..])
            }
        }
        for path in &self.reject_enums {
            if !reject(&mut candidate.fields, &path.split('.').collect::<Vec<_>>()) {
                return Err(format!("Unknown enum rejection field {path}").into());
            }
        }
        let mut document = candidate.document(&destination.resource_type)?;
        let mut found = HashSet::new();
        for (index, member) in document.definitions().to_vec().iter().enumerate() {
            document = document.select(index);
            for (ordinal, field) in member.fields.iter().enumerate() {
                let prefix = member
                    .header
                    .rx_name
                    .strip_prefix(&destination.resource_type)
                    .unwrap_or("")
                    .trim_start_matches('.');
                let path = if prefix.is_empty() {
                    field.name.clone()
                } else {
                    format!("{prefix}.{}", field.name)
                };
                let width = if let Some(width) = self.widths.get(&path) {
                    if field.base_kind()[0] == pil_codec::authoring_language::language::ENUM
                        && *width > 0
                    {
                        return Err(format!(
                            "Reject the inferred enum for {path} before setting a scalar width"
                        )
                        .into());
                    }
                    found.insert(path);
                    Some(*width)
                } else if self.variable_text
                    && field.base_kind() == [pil_codec::authoring_language::language::TSTR, 0]
                {
                    Some(0)
                } else {
                    None
                };
                if let Some(width) = width {
                    document = document.replace_field(
                        ordinal,
                        data_seeds::doc::Field::from_field(field.clone()).size(width.into()),
                    );
                }
            }
        }
        if found.len() != self.widths.len() {
            return Err("Unknown object width override".into());
        }
        let document = stamp(document.select(0), 1, 0)?;
        let rx = data_seeds::ports::model::bind(
            document.bytes()?,
            Base::Object,
            true,
            &self.id_field,
            "",
        )?;
        Ok(rx)
    }
}
