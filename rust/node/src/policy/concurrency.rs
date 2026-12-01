//! Server-wide listener limits, read when the corresponding runtime starts.
use super::*;
use serde::Deserialize;

pub(crate) const TEMPLATE: &str = include_str!("../../trunk.conf");

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Concurrency {
    pub io_threads: usize,
    pub blocking_threads: usize,
    pub postgres_connections: usize,
    pub secure_connections: usize,
    pub stream_sessions: usize,
    pub registrations: usize,
}

pub(crate) fn maximum(key: &str) -> Option<u64> {
    Some(match key {
        "concurrency.io_threads" | "concurrency.registrations" => 64,
        "concurrency.blocking_threads" => 512,
        "concurrency.postgres_connections" => 1024,
        "concurrency.secure_connections" | "concurrency.stream_sessions" => 4096,
        _ => return None,
    })
}

fn defaults() -> &'static Map<String, Value> {
    static DEFAULTS: std::sync::LazyLock<Map<String, Value>> = std::sync::LazyLock::new(|| {
        let doc: Value = toml::from_str(TEMPLATE).expect("built-in trunk.conf");
        doc["policy"]["concurrency"]
            .as_object()
            .expect("listener settings")
            .clone()
    });
    &DEFAULTS
}

pub(crate) fn limits() -> Map<String, Value> {
    defaults()
        .iter()
        .map(|(field, default)| {
            let key = format!("concurrency.{field}");
            let max = maximum(&key).expect("known concurrency field");
            (key, json!({"min":1,"max":max,"fallback":default}))
        })
        .collect()
}

impl Concurrency {
    pub(crate) fn load(node: &Node) -> Result<Self> {
        let mut values = defaults().clone();
        for (key, value) in node.effective_policy(&[])? {
            if key == "concurrency" {
                return Err("Expected [policy.concurrency] in trunk.conf".into());
            }
            let Some(field) = key.strip_prefix("concurrency.") else {
                continue;
            };
            let max = maximum(&key).ok_or_else(|| format!("Unknown setting {key}"))?;
            if !value.as_u64().is_some_and(|n| (1..=max).contains(&n)) {
                return Err(format!("{key} must be a whole number from 1 to {max}").into());
            }
            values.insert(field.to_owned(), value);
        }
        Ok(serde_json::from_value(Value::Object(values))?)
    }

    pub(crate) fn runtime(&self) -> Result<tokio::runtime::Runtime> {
        Ok(tokio::runtime::Builder::new_multi_thread()
            .worker_threads(self.io_threads)
            .max_blocking_threads(self.blocking_threads)
            .enable_all()
            .build()?)
    }
}
