//! Explicit deployment settings. Process variables take precedence over file values.
use std::{collections::HashMap, path::Path};
use trunk_node::Result;
#[derive(Default)]
pub(super) struct Settings(HashMap<String, String>);
impl Settings {
    pub fn read(path: Option<&Path>) -> Result<Self> {
        let mut values = HashMap::new();
        if let Some(path) = path {
            for (i, line) in std::fs::read_to_string(path)?.lines().enumerate() {
                let line = line.trim();
                if line.is_empty() || line.starts_with('#') {
                    continue;
                }
                let line = line.strip_prefix("export ").unwrap_or(line).trim_start();
                let (key, raw) = line
                    .split_once('=')
                    .ok_or_else(|| format!("Invalid setting on line {}", i + 1))?;
                let key = key.trim();
                if key.is_empty()
                    || !key.bytes().enumerate().all(|(i, b)| {
                        b.is_ascii_alphabetic() || b == b'_' || i > 0 && b.is_ascii_digit()
                    })
                {
                    return Err(format!("Invalid setting name on line {}", i + 1).into());
                }
                let raw = raw.trim();
                let value = if raw.starts_with(['\'', '"']) {
                    let (v, tail) = raw[1..]
                        .split_once(raw.as_bytes()[0] as char)
                        .ok_or_else(|| format!("Unterminated setting on line {}", i + 1))?;
                    if !tail.trim().is_empty() && !tail.trim().starts_with('#') {
                        return Err(format!("Invalid setting on line {}", i + 1).into());
                    }
                    v
                } else if raw.starts_with('#') {
                    ""
                } else {
                    raw.split_once(" #").map_or(raw, |(v, _)| v.trim_end())
                };
                if values.insert(key.into(), value.into()).is_some() {
                    return Err(format!("Duplicate setting {key}").into());
                }
            }
        }
        Ok(Self(values))
    }
    pub fn get(&self, key: &str) -> Result<Option<String>> {
        let v = match std::env::var(key) {
            Ok(v) => Some(v),
            Err(std::env::VarError::NotPresent) => self.0.get(key).cloned(),
            Err(e) => return Err(e.into()),
        };
        Ok(v.filter(|s| !s.is_empty()))
    }
}
