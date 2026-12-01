//! Both onboarding actions validate the same input and register the same measured model.
use super::Upload;
use crate::Result;
use data_seeds::{
    TIME_HOUR_MS,
    doc::source::{Candidate, Limits},
    ports::{
        format::Profile,
        import::{Column, EnumMode, Mapping},
    },
    registration::ingress::recovery,
    statistics::{Profile as StatisticsProfile, Statistics},
};
use serde::{
    Deserialize,
    de::{Deserializer, Error as _, SeqAccess, Visitor},
};
use std::{
    collections::BTreeMap,
    fmt,
    fs::{File, OpenOptions},
    io::{BufRead, BufReader, BufWriter, Read, Seek, Write},
    path::{Path, PathBuf},
};

#[derive(serde::Serialize, Deserialize)]
#[serde(untagged)]
pub enum DatasetMapping {
    Reviewed(Mapping),
    Events(EventOptions),
    Objects(super::objects::ObjectOptions),
    Authored(super::reviewed::ReviewedSchema),
}
impl From<Mapping> for DatasetMapping {
    fn from(mapping: Mapping) -> Self {
        Self::Reviewed(mapping)
    }
}

#[derive(serde::Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EventOptions {
    #[serde(default)]
    pub reject_enums: Vec<String>,
    #[serde(default)]
    pub variable_text: bool,
    pub time_field: String,
    pub time_format: String,
    #[serde(default)]
    pub log: bool,
    pub format: Option<Profile>,
    #[serde(default)]
    pub annotations: BTreeMap<String, Vec<String>>,
}
pub(crate) struct Prepared {
    pub rx: Vec<u8>,
    pub profile: StatisticsProfile,
}
pub(super) struct History<'a> {
    directory: &'a Path,
    publish: bool,
    pub(super) clock: u64,
    pub hours: BTreeMap<u64, PathBuf>,
    pub count: u64,
    pub first: u64,
    pub last: u64,
}

impl<'a> History<'a> {
    pub fn new(directory: &'a Path, publish: bool, clock: u64) -> Self {
        Self {
            directory,
            publish,
            clock,
            hours: BTreeMap::new(),
            count: 0,
            first: u64::MAX,
            last: 0,
        }
    }
    pub fn record(&mut self, time: u64, pill: &[u8]) -> Result<()> {
        if time > self.clock {
            return Err(format!("Record {} is in the future", self.count + 1).into());
        }
        self.count += 1;
        self.first = self.first.min(time);
        self.last = self.last.max(time);
        if !self.publish {
            return Ok(());
        }
        let hour = time / TIME_HOUR_MS * TIME_HOUR_MS;
        if self.hours.len() >= 100_000 && !self.hours.contains_key(&hour) {
            return Err("Import exceeds 100000 hourly partitions".into());
        }
        let path = self
            .hours
            .entry(hour)
            .or_insert_with(|| self.directory.join(format!("{hour}.pack")));
        let mut output = OpenOptions::new().create(true).append(true).open(path)?;
        if output.metadata()?.len() + pill.len() as u64 + recovery::PREFIX as u64 > 24 << 20 {
            return Err(format!("Hour {hour} exceeds this node's import memory budget").into());
        }
        output.write_all(&recovery::prefix(1, pill)?)?;
        output.write_all(pill)?;
        Ok(())
    }
}

// Feed JSON arrays to the same DOC record reader as JSONL without loading the array in RAM.
struct JsonArray<'a>(&'a mut BufWriter<File>);
impl<'de> Visitor<'de> for JsonArray<'_> {
    type Value = ();
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a JSON array of objects")
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> std::result::Result<(), A::Error> {
        while let Some(raw) = seq.next_element::<Box<serde_json::value::RawValue>>()? {
            if raw.get().len() > Limits::default().record_bytes {
                return Err(A::Error::custom("Record exceeds the DOC size limit"));
            }
            for line in raw.get().lines() {
                self.0
                    .write_all(line.trim().as_bytes())
                    .map_err(A::Error::custom)?;
            }
            self.0.write_all(b"\n").map_err(A::Error::custom)?;
        }
        Ok(())
    }
}

impl Upload {
    pub(super) fn prepare(
        &self,
        registry: &trie_trunk_taxonomy::Trunk,
        history: &mut History,
    ) -> Result<Prepared> {
        let prepared = self.profile_definition(registry, history)?;
        if history.count == 0 || prepared.profile.records != history.count {
            return Err("The complete dataset must be assessed before registration".into());
        }
        Ok(prepared)
    }

    fn profile_definition(
        &self,
        registry: &trie_trunk_taxonomy::Trunk,
        history: &mut History,
    ) -> Result<Prepared> {
        let mut file = File::open(self.root.join("source"))?;
        let mut format = match &self.mapping {
            DatasetMapping::Reviewed(m) => Some(m.format.clone()),
            DatasetMapping::Events(m) => m.format.clone(),
            DatasetMapping::Objects(options) => Some(options.format.clone()),
            DatasetMapping::Authored(_) => Some(Profile::default()),
        };
        if format.as_ref().is_none_or(|f| f.kind == "jsonl") {
            let mut reader = BufReader::new(&mut file);
            if reader.skip_while_space()? == Some(b'[') {
                let mut writer = BufWriter::new(tempfile::tempfile_in(&self.root)?);
                let mut json = serde_json::Deserializer::from_reader(reader);
                json.deserialize_seq(JsonArray(&mut writer))?;
                json.end()?;
                file = writer.into_inner()?;
            }
            file.rewind()?;
        }
        if let DatasetMapping::Objects(options) = &self.mapping {
            if options.format != Profile::default() {
                file = object_source(file, &options.format, &self.root)?;
                format = Some(Profile { embedded: options.format.embedded.clone(), ..Default::default() });
            }
        }
        let mut candidate = Candidate::sample_observing(
            BufReader::new(&file),
            data_seeds::ports::profile_limits(),
            Some(file.metadata()?.len()),
            format,
            |_| Ok(()),
        )?;
        if let Some(failure) = candidate.failures.first() {
            return Err(failure.message.clone().into());
        }
        if !candidate.complete || candidate.records == 0 {
            return Err("A complete, nonempty dataset is required".into());
        }
        file.rewind()?;
        let mut mapping = match &self.mapping {
            DatasetMapping::Authored(schema) => {
                let prepared = schema.events(file, history)?;
                if history.count != candidate.records as u64 {
                    return Err("Incomplete reviewed source".into());
                }
                return Ok(prepared);
            }
            DatasetMapping::Objects(options) => {
                return options.prepare(registry, &self.destination, &mut candidate, file, history);
            }
            DatasetMapping::Reviewed(mapping) => mapping.clone(),
            DatasetMapping::Events(options) => {
                for field in options
                    .annotations
                    .keys()
                    .chain(options.reject_enums.iter())
                {
                    if !candidate.fields.iter().any(|f| &f.name == field) {
                        return Err(format!("Unknown mapping field {field}").into());
                    }
                }
                Mapping {
                    name: self.destination.resource_type.clone(),
                    log: options.log,
                    format: candidate.profile.clone(),
                    time_field: options.time_field.clone(),
                    time_format: options.time_format.clone(),
                    fields: candidate
                        .fields
                        .iter()
                        .map(|f| {
                            let scalar = matches!(
                                f.kind.as_str(),
                                "uint" | "int" | "float" | "bool" | "tstr"
                            );
                            let numeric_array = f.numeric_array.clone();
                            Column {
                                name: f.name.clone(),
                                kind: if numeric_array.is_some() {
                                    "array".into()
                                } else if scalar {
                                    f.kind.clone()
                                } else {
                                    "any".into()
                                },
                                size: if numeric_array.is_none()
                                    && scalar
                                    && !(options.variable_text && f.kind == "tstr")
                                {
                                    f.size
                                } else {
                                    0
                                },
                                numeric_array,
                                enum_mode: options
                                    .reject_enums
                                    .contains(&f.name)
                                    .then_some(EnumMode::Scalar),
                                annotations: options
                                    .annotations
                                    .get(&f.name)
                                    .cloned()
                                    .unwrap_or_default(),
                                ..Default::default()
                            }
                        })
                        .collect(),
                }
            }
        };
        for column in &mut mapping.fields {
            if column.exclude
                || column.source() == mapping.time_field
                || column.enum_mode == Some(EnumMode::Scalar)
                || !column.values.is_empty()
            {
                continue;
            }
            if let Some(field) = candidate.fields.iter().find(|f| {
                f.name == column.source() && f.kind == column.kind && !f.enum_values.is_empty()
            }) {
                column.values = field.enum_values.iter().map(|c| c.value.clone()).collect();
                column.enum_mode.get_or_insert(EnumMode::Variable);
            }
        }
        let plan = match self.mapping {
            DatasetMapping::Events(_) => mapping.prepare_inferred(&candidate)?,
            _ => mapping.prepare()?,
        };
        let mut rows = mapping
            .format
            .reader(BufReader::new(file), Limits::default().record_bytes)?;
        let mut statistics = Statistics::default();
        let mut entropy = BufReader::new(File::open("/dev/urandom")?);
        while let Some(event) = rows.next()? {
            let mut random = [0; 10];
            entropy.read_exact(&mut random)?;
            let (time, pill) = plan
                .encode_event(&event, random)
                .map_err(|e| format!("Record {}: {e}", history.count + 1))?;
            statistics.observe_mapped(&event, &mapping)?;
            history.record(time, &pill)?;
        }
        if history.count != candidate.records as u64 {
            return Err("Record count differs from DOC assessment".into());
        }
        Ok(Prepared {
            rx: plan.document.bytes()?.to_vec(),
            profile: statistics.for_mapping(&mapping),
        })
    }
}

// Revision processing seeks back through the source by object and revision.
// Normalize once so every pass sees the same fields and numeric lexemes.
fn object_source(file: File, profile: &Profile, root: &Path) -> Result<File> {
    use data_seeds::ports::format::Cell;
    use serde_json::value::{RawValue, to_raw_value};

    fn raw(cell: Cell) -> Result<Box<RawValue>> {
        Ok(match cell {
            Cell::Json(value) => value,
            Cell::Text(text) => to_raw_value(&text)?,
            Cell::Null => to_raw_value(&())?,
            Cell::List(cells) => {
                to_raw_value(&cells.into_iter().map(raw).collect::<Result<Vec<_>>>()?)?
            }
        })
    }
    let mut rows = profile.reader(BufReader::new(file), Limits::default().record_bytes)?;
    let mut output = BufWriter::new(tempfile::tempfile_in(root)?);
    while let Some(row) = rows.next()? {
        let values = row
            .fields
            .into_iter()
            .map(|(key, cell)| Ok((key, raw(cell)?)))
            .collect::<Result<BTreeMap<_, _>>>()?;
        serde_json::to_writer(&mut output, &values)?;
        output.write_all(b"\n")?;
    }
    let mut file = output.into_inner()?;
    file.rewind()?;
    Ok(file)
}

trait JsonStart: BufRead {
    fn skip_while_space(&mut self) -> std::io::Result<Option<u8>> {
        loop {
            let bytes = self.fill_buf()?;
            if bytes.is_empty() {
                return Ok(None);
            }
            if let Some(byte) = bytes.iter().find(|b| !b.is_ascii_whitespace()) {
                return Ok(Some(*byte));
            }
            let count = bytes.len();
            self.consume(count);
        }
    }
}
impl<R: BufRead> JsonStart for R {}
