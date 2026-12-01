//! One registration transaction for every node entry point.
use crate::{Document, Error, SeedDefinition, doc, error};
use std::collections::BTreeMap;
use trie_trunk_taxonomy::{
    Trunk,
    registration::{Registration, Selection},
};

#[derive(Clone, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub cache: String,
    pub service: String,
    pub resource: String,
    pub resource_type: String,
    #[serde(default)]
    pub level: String,
    pub file: String,
    #[serde(default)]
    pub binding: BTreeMap<String, serde_json::Value>,
    #[serde(default)]
    pub selection: Option<Selection>,
}

pub struct Registered {
    pub trie: Trunk,
    pub document: Document,
    pub summaries: Option<Document>,
    pub branch: u16,
}

impl Request {
    pub fn set_sample(&mut self, profile: &crate::statistics::Profile) -> Result<(), Error> {
        if profile.records == 0 || profile.state_trie.path.is_empty() || profile.state_trie.edges.is_empty() {
            return Err(error("The supplied sample produced no measurable state edges"));
        }
        self.binding.insert("shape_fields".into(), serde_json::json!(profile.shape_fields));
        self.binding.insert("onboarding_records".into(), profile.records.into());
        self.binding.insert("state_trie".into(), serde_json::to_value(&profile.state_trie).map_err(|e| error(e.to_string()))?);
        Ok(())
    }

    /// Zero is reserved for a Definition explicitly created without source data.
    pub fn require_onboarding(binding: &BTreeMap<String, serde_json::Value>) -> Result<(), Error> {
        match (binding.get("onboarding_records").and_then(|v| v.as_u64()), binding.get("state_trie")) {
            (Some(0), None) => Ok(()),
            (Some(1..), Some(plan)) if plan["path"].as_array().is_some_and(|p| !p.is_empty())
                && plan["edges"].as_object().is_some_and(|e| !e.is_empty()) => Ok(()),
            _ => Err(error("Onboard the source with Sample or Import, or explicitly register a fresh Definition without data")),
        }
    }

    pub fn prepare(
        &self,
        trie: &Trunk,
        bytes: &[u8],
        previous: &[u8],
        summaries: &[u8],
    ) -> Result<Registered, Error> {
        if self.binding.contains_key("path") {
            return Err(error("State paths are derived from sample or ingestion statistics"));
        }
        if let Some(spec) = self.binding.get("state_trie") {
            let plan: crate::statistics::StateTrie =
                serde_json::from_value(spec.clone()).map_err(|e| error(e.to_string()))?;
            if plan.edges.is_empty() || plan.path.is_empty() {
                return Err(error("The supplied sample produced no measurable state edges"));
            }
        }
        let document = doc::read(bytes)?;
        if !previous.is_empty() {
            let before = doc::read(previous)?;
            for member in before.definitions() {
                let h = &member.header;
                let next = document.member(&h.namespace, &h.rx_name, h.rx_major, h.rx_minor)?;
                if document.definitions()[next].header.rx_hash != h.rx_hash {
                    return Err(error(
                        "Definition replacement would change a published schema",
                    ));
                }
            }
        }
        let (mut trie, registered) = trie
            .registration_selected(
                Registration {
                    cache: &self.cache,
                    service: &self.service,
                    resource: &self.resource,
                    resource_type: &self.resource_type,
                    level: &self.level,
                    file: &self.file,
                },
                &document,
                Some(self.binding.clone()),
                self.selection.as_ref(),
            )
            .map_err(error)?;
        let selected = match &self.selection {
            Some(s) => document.member(&s.namespace, &s.name, s.major, s.minor)?,
            None => 0,
        };
        let source = SeedDefinition::prescribe_member(&document, selected)?;
        if trie.route(registered.branch).map_err(error)?.base == Some(trie_trunk_taxonomy::base::Base::Object) {
            if let Some(spec) = self.binding.get("state_trie") {
                let plan = serde_json::from_value(spec.clone()).map_err(|e| error(e.to_string()))?;
                let mut tree = crate::LeafTrie::new(source.clone());
                crate::statistics::object::ObjectPlacement::prepare(source, &plan, &mut tree)?;
            }
            return Ok(Registered { trie, document, summaries: None, branch: registered.branch });
        }
        if let Some(spec) = self.binding.get("state_trie") {
            super::ingress::StatePaths::profile(&source,spec)?;
        }
        let summaries = {
            let mut definitions = if summaries.is_empty() {
                crate::summaries::SummaryDefinitions::new()
            } else {
                crate::summaries::SummaryDefinitions::read(summaries)?
            };
            definitions.prescribe(source, crate::summaries::SUMMARY_DAY_ROWS)?;
            let document = definitions
                .document()?
                .ok_or_else(|| error("missing summary Definitions"))?;
            trie = trie
                .register_summaries(registered.branch, super::ingress::SUMMARY_FILE, &document)
                .map_err(error)?;
            Some(document)
        };
        Ok(Registered {
            trie,
            document,
            summaries,
            branch: registered.branch,
        })
    }
}
