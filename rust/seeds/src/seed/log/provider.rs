//! Bind the provider's nested record vocabulary to the selected DOC ordinals once.
use super::{Definition, Logger, Style, canonical_field};
use crate::{Error, error, metadata};
use ciborium::Value;
use serde::Deserialize;
use std::{
    cmp::Reverse,
    collections::HashMap,
    sync::{Arc, OnceLock},
};

#[derive(Clone, Copy)]
pub enum Provider {
    OpenTelemetry,
    Datadog,
}

#[derive(Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Cast {
    Identity,
    ScaleExact,
    DecimalToInteger,
    MetadataLabel,
}

#[derive(Deserialize)]
struct Rule {
    from: Vec<String>,
    to: String,
    cast: Cast,
    #[serde(default)]
    priority: u32,
    #[serde(default)]
    numerator: u64,
    #[serde(default)]
    denominator: u64,
}

#[derive(Deserialize)]
struct Profile {
    source: String,
    fields: Vec<Rule>,
}

pub struct ProviderPlan {
    logger: Logger,
    rules: Vec<(usize, &'static Rule)>,
}

impl ProviderPlan {
    pub fn new(def: &Arc<Definition>, provider: Provider) -> Result<Self, Error> {
        static PROFILES: OnceLock<Vec<Profile>> = OnceLock::new();
        let profiles = PROFILES.get_or_init(|| {
            serde_json::from_str(include_str!(
                "../../../../../definitions/logs/synonyms.json"
            ))
            .expect("checked-in log mappings")
        });
        let prefix = match (def.namespace.as_str(), def.name.as_str()) {
            ("", "log") => "log".into(),
            ("log", name) => format!("log-{name}"),
            _ => return Err(error("No provider mapping for this Definition")),
        };
        let suffix = match provider {
            Provider::OpenTelemetry => "opentelemetry",
            Provider::Datadog => "datadog",
        };
        let source = format!("{prefix}_{suffix}");
        let profile = profiles
            .iter()
            .find(|p| p.source == source)
            .ok_or_else(|| error(format!("Unknown provider profile {source}")))?;
        let mut rules = Vec::new();
        for rule in &profile.fields {
            let ordinal = def
                .rx
                .field_ordinal(canonical_field(&rule.to))
                .ok_or_else(|| error(format!("Unbound {source} mapping to {}", rule.to)))?;
            rules.push((ordinal, rule));
        }
        rules.sort_by_key(|(_, r)| (r.cast == Cast::MetadataLabel, Reverse(r.priority.max(1))));
        Ok(Self {
            logger: def.logger(Style::Trunk)?,
            rules,
        })
    }

    /// Convert one provider record. Preserve unknown and conflicting lower-priority
    /// values in their original containers under the Definition's extension field.
    pub fn encode(
        &self,
        mut record: Value,
        unix_ns: u64,
        entropy: &[u8; 10],
    ) -> Result<Vec<u8>, Error> {
        if !record.is_map() {
            return Err(error("Provider record requires a map"));
        }
        let mut event = self.logger.event(unix_ns, entropy)?;
        let mut assigned = HashMap::<usize, (Value, u32)>::new();
        for &(ordinal, rule) in &self.rules {
            let Some(raw) = lookup(&record, &rule.from) else {
                continue;
            };
            let previous = assigned.get(&ordinal);
            let value = if raw.is_null() {
                Value::Null
            } else {
                match rule.cast {
                    Cast::Identity => raw.clone(),
                    Cast::ScaleExact => scale(raw, rule.numerator, rule.denominator)?,
                    Cast::DecimalToInteger => raw
                        .as_text()
                        .and_then(|s| s.parse::<u64>().ok())
                        .ok_or_else(|| error("Expected unsigned decimal text"))?
                        .into(),
                    Cast::MetadataLabel => {
                        let label = raw
                            .as_text()
                            .ok_or_else(|| error("Expected a provider label"))?;
                        let profile = self
                            .logger
                            .definition
                            .metadata(ordinal)
                            .ok_or_else(|| error("Missing label metadata"))?;
                        let mut codes = profile.values.iter().filter_map(|m| {
                            match (&m.value, m.label == label) {
                                (metadata::Value::Integer(v), true) => Some(Value::from(*v)),
                                _ => None,
                            }
                        });
                        let Some(code) = codes.next() else { continue };
                        if codes.next().is_some() || previous.is_some_and(|(v, _)| *v != code) {
                            continue;
                        }
                        code
                    }
                }
            };
            if let Some((existing, priority)) = previous {
                if *existing != value {
                    if *priority <= rule.priority.max(1) {
                        return Err(error(format!(
                            "Conflicting provider values for {}",
                            rule.to
                        )));
                    }
                    continue;
                }
            } else {
                event.set_at(ordinal, canonical_field(&rule.to), value.clone())?;
                assigned.insert(ordinal, (value, rule.priority.max(1)));
            }
            consume(&mut record, &rule.from);
        }
        let extras = record.into_map().unwrap();
        if !extras.is_empty() && !self.logger.custom_fields() {
            return Err(error("Unmapped provider fields require @fields"));
        }
        for (key, value) in extras {
            let key = key
                .into_text()
                .map_err(|_| error("Expected text provider field name"))?;
            if event.custom.insert(key, value).is_some() {
                return Err(error("Duplicate provider field"));
            }
        }
        event.encode()
    }
}

fn lookup<'a>(mut v: &'a Value, path: &[String]) -> Option<&'a Value> {
    for key in path {
        v = &v
            .as_map()?
            .iter()
            .find(|(k, _)| k.as_text() == Some(key))?
            .1;
    }
    Some(v)
}

fn consume(v: &mut Value, path: &[String]) {
    let entries = v.as_map_mut().expect("matched provider path");
    let i = entries
        .iter()
        .position(|(k, _)| k.as_text() == Some(&path[0]))
        .unwrap();
    if path.len() > 1 {
        consume(&mut entries[i].1, &path[1..]);
        if !entries[i].1.as_map().unwrap().is_empty() {
            return;
        }
    }
    entries.remove(i);
}

fn scale(v: &Value, numerator: u64, denominator: u64) -> Result<Value, Error> {
    if denominator == 0 || numerator == 0 {
        return Err(error("Invalid provider scale"));
    }
    let n = match v {
        Value::Integer(n) => {
            u64::try_from(*n).map_err(|_| error("Expected nonnegative provider value"))?
        }
        Value::Float(f) if f.is_finite() && *f >= 0.0 => {
            use num_rational::BigRational;
            use num_traits::ToPrimitive;
            let factor = BigRational::new(numerator.into(), denominator.into());
            let result = BigRational::from_float(*f).unwrap() * factor;
            if !result.is_integer() {
                return Err(error("Inexact provider scale"));
            }
            return Ok(result
                .to_integer()
                .to_u64()
                .ok_or_else(|| error("Provider scale overflow"))?
                .into());
        }
        _ => return Err(error("Expected integral provider value")),
    };
    let product = u128::from(n) * u128::from(numerator);
    if product % u128::from(denominator) != 0 {
        return Err(error("Inexact provider scale"));
    }
    Ok(u64::try_from(product / u128::from(denominator))
        .map_err(|_| error("Provider scale overflow"))?
        .into())
}
