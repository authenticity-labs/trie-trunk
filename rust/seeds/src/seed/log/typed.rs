//! Typed producer APIs for registered log definitions.
use super::{Event, Logger, Style};
use crate::{Error, SeedDefinition, error};
use ciborium::Value;
use std::marker::PhantomData;

pub struct Trunk;
pub struct OpenTelemetry;

/// Prepare once and share between producers. Each event has its own PIL builder.
pub struct TypedLogger<K, S = Trunk> {
    plan: Logger,
    kind: PhantomData<(K, S)>,
}

macro_rules! profile {
    ($kind:ident, $factory:ident, $name:literal) => {
        pub struct $kind;
        pub fn $factory() -> Result<TypedLogger<$kind>, Error> {
            let definition =
                SeedDefinition::read(builtin($name).expect("generated log definition"))?;
            Ok(TypedLogger::new(definition.logger(Style::Trunk)?))
        }
    };
}

/// Select a log vocabulary while retaining the registered DOC layout.
///
/// ```
/// use data_seeds::seed::log;
/// # fn example() -> Result<(), data_seeds::Error> {
/// let logger = log::http()?.opentelemetry()?;
/// let mut event = logger.event()?;
/// event.http_request_method("GET")?.http_response_status_code(200)?;
/// let pil = event.encode()?;
/// # Ok(()) }
/// ```
///
/// ```compile_fail
/// # fn example() -> Result<(), data_seeds::Error> {
/// let logger = data_seeds::seed::log::http()?;
/// logger.event()?.rows(10)?; // rows is a Query field
/// # Ok(()) }
/// ```
impl<K> TypedLogger<K, Trunk> {
    pub fn opentelemetry(self) -> Result<TypedLogger<K, OpenTelemetry>, Error> {
        Ok(TypedLogger::new(
            self.plan.definition.logger(Style::OpenTelemetry)?,
        ))
    }
}

impl<K, S> TypedLogger<K, S> {
    fn new(plan: Logger) -> Self {
        Self {
            plan,
            kind: PhantomData,
        }
    }

    pub fn definition(&self) -> &SeedDefinition {
        &self.plan.definition
    }

    /// Capture system time and fresh UUID entropy. On WASM, use the host's clock
    /// and entropy with `event_at`.
    #[cfg(not(target_family = "wasm"))]
    pub fn event(&self) -> Result<TypedEvent<'_, K, S>, Error> {
        use std::time::{SystemTime, UNIX_EPOCH};
        let ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| error("Log clock precedes the Unix epoch"))?
            .as_nanos()
            .try_into()
            .map_err(|_| error("Log clock exceeds the Unix nanosecond range"))?;
        let mut entropy = vec![0; 10];
        getrandom::fill(&mut entropy).map_err(|e| error(e.to_string()))?;
        Ok(TypedEvent::new(
            self.plan
                .start_event(ns, pil_codec::api::Input::Owned(entropy))?,
        ))
    }

    /// Use a captured Unix timestamp (nanoseconds) and ten bytes of UUID entropy.
    pub fn event_at<'a>(
        &'a self,
        unix_ns: u64,
        entropy: &'a [u8; 10],
    ) -> Result<TypedEvent<'a, K, S>, Error> {
        Ok(TypedEvent::new(self.plan.event(unix_ns, entropy)?))
    }
}

pub struct TypedEvent<'a, K, S> {
    inner: Event<'a>,
    kind: PhantomData<(K, S)>,
}

impl<'a, K, S> TypedEvent<'a, K, S> {
    fn new(inner: Event<'a>) -> Self {
        Self {
            inner,
            kind: PhantomData,
        }
    }

    fn set_member(
        &mut self,
        ordinal: usize,
        field: &str,
        value: impl Into<Value>,
    ) -> Result<&mut Self, Error> {
        self.inner.set_at(ordinal, field, value.into())?;
        Ok(self)
    }

    pub fn field(&mut self, name: &str, value: impl Into<Value>) -> Result<&mut Self, Error> {
        self.inner.field(name, value)?;
        Ok(self)
    }

    pub fn encode(self) -> Result<Vec<u8>, Error> {
        self.inner.encode()
    }
}

/// Checkpoint timings are microseconds. An omitted member stays absent.
#[derive(Debug, Default)]
pub struct QueryCheckpoint {
    pub name: Option<String>,
    pub start: Option<f64>,
    pub duration: Option<f64>,
}

impl From<QueryCheckpoint> for Value {
    fn from(checkpoint: QueryCheckpoint) -> Self {
        let mut fields = Vec::with_capacity(3);
        if let Some(name) = checkpoint.name {
            fields.push(("name".into(), name.into()));
        }
        if let Some(start) = checkpoint.start {
            fields.push(("start".into(), start.into()));
        }
        if let Some(duration) = checkpoint.duration {
            fields.push(("duration".into(), duration.into()));
        }
        Value::Map(fields)
    }
}

// Both vocabularies bind the same RX member. The prepared logger applies the
// Definition's provider-specific unit conversion.
macro_rules! setters {
    ($kind:ty; $( $ordinal:literal: $native:ident / $otel:ident ($v:ident : $ty:ty) => $val:expr; )+) => {
        impl TypedEvent<'_, $kind, Trunk> {
            $(pub fn $native(&mut self, $v: $ty) -> Result<&mut Self, Error> {
                self.set_member($ordinal, stringify!($native), $val)
            })+
        }
        impl TypedEvent<'_, $kind, OpenTelemetry> {
            #[cfg(test)]
            const METHOD_NAMES: &'static [(&'static str, &'static str)] =
                &[$((stringify!($native), stringify!($otel))),+];
            $(pub fn $otel(&mut self, $v: $ty) -> Result<&mut Self, Error> {
                self.set_member($ordinal, stringify!($native), $val)
            })+
        }
    };
}

include!("generated.rs");

#[cfg(test)]
mod tests {
    use super::*;
    // OTel aliases in the RX may be dotted or CamelCase.
    fn method_name(alias: &str) -> String {
        let mut name = String::new();
        for c in alias.chars() {
            if c == '.' {
                name.push('_');
            } else {
                if c.is_ascii_uppercase() && !name.is_empty() && !name.ends_with('_') {
                    name.push('_');
                }
                name.push(c.to_ascii_lowercase());
            }
        }
        name
    }

    #[test]
    fn every_registered_option_has_a_typed_setter_in_both_vocabularies() {
        for (logger, methods) in [
            (
                http().unwrap().opentelemetry().unwrap().plan,
                TypedEvent::<Http, OpenTelemetry>::METHOD_NAMES,
            ),
            (
                database().unwrap().opentelemetry().unwrap().plan,
                TypedEvent::<Database, OpenTelemetry>::METHOD_NAMES,
            ),
            (
                generic().unwrap().opentelemetry().unwrap().plan,
                TypedEvent::<Generic, OpenTelemetry>::METHOD_NAMES,
            ),
            (
                query().unwrap().opentelemetry().unwrap().plan,
                TypedEvent::<Query, OpenTelemetry>::METHOD_NAMES,
            ),
            (
                security().unwrap().opentelemetry().unwrap().plan,
                TypedEvent::<Security, OpenTelemetry>::METHOD_NAMES,
            ),
            (
                system().unwrap().opentelemetry().unwrap().plan,
                TypedEvent::<System, OpenTelemetry>::METHOD_NAMES,
            ),
            (
                messaging().unwrap().opentelemetry().unwrap().plan,
                TypedEvent::<Messaging, OpenTelemetry>::METHOD_NAMES,
            ),
            (
                workflow().unwrap().opentelemetry().unwrap().plan,
                TypedEvent::<Workflow, OpenTelemetry>::METHOD_NAMES,
            ),
            (
                task().unwrap().opentelemetry().unwrap().plan,
                TypedEvent::<Task, OpenTelemetry>::METHOD_NAMES,
            ),
            (
                job().unwrap().opentelemetry().unwrap().plan,
                TypedEvent::<Job, OpenTelemetry>::METHOD_NAMES,
            ),
        ] {
            let expected: std::collections::BTreeMap<_, _> = logger
                .options()
                .iter()
                .map(|o| (o.field.as_str(), method_name(&o.name)))
                .collect();
            let actual: std::collections::BTreeMap<_, _> = methods
                .iter()
                .map(|&(field, alias)| (field, alias.to_owned()))
                .collect();
            assert_eq!(expected, actual);
            assert!(logger.custom_fields());
        }
    }
}
