//! Transport observations use the existing log.http model and ordinary ingress.
use crate::{Destination, Node, Result};
use data_seeds::seed::log::{self, Http, TypedLogger};
use std::{collections::BTreeMap, sync::Arc};

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Observation {
    pub resource: String,
    pub time: u64,
    pub duration: u64,
    pub method: String,
    pub route: String,
    pub status: u16,
    pub bytes: u64,
    pub protocol: String,
    pub selection: String,
}

pub struct Logs {
    node: Arc<Node>,
    branches: BTreeMap<String, u16>,
    logger: TypedLogger<Http>,
}
impl Node {
    pub fn logs(self: &Arc<Self>, cache: &str, resources: &[String]) -> Result<Logs> {
        let logger = log::http()?;
        let bytes = logger.definition().prescription().bytes();
        let mut branches = BTreeMap::new();
        for resource in resources {
            let branch = self.register_fresh(
                &Destination {
                    cache: cache.into(),
                    service: "trie-trunk".into(),
                    resource: resource.clone(),
                    resource_type: "http".into(),
                    file: "log.http.rx".into(),
                },
                bytes,
            )?;
            branches.insert(resource.clone(), branch);
        }
        Ok(Logs {
            node: self.clone(),
            branches,
            logger,
        })
    }
}
impl Logs {
    pub fn write(&self, observation: Observation) -> Result<()> {
        let branch = *self
            .branches
            .get(&observation.resource)
            .ok_or("Unknown resource observation")?;
        let mut event = self.logger.event()?;
        event
            .time(observation.time)?
            .level(if observation.status >= 400 { 17 } else { 9 })?
            .method(&observation.method)?
            .route(&observation.route)?
            .status(observation.status)?
            .duration(observation.duration)?
            .response_size(observation.bytes)?
            .protocol(&observation.protocol)?
            .field("selection", observation.selection)?;
        self.node
            .ingest(branch, &event.encode()?, crate::ingress::now())?;
        Ok(())
    }
}
