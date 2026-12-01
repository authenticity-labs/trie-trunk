//! Every append block adds a contiguous set of immutable leaf IDs. Its end is
//! a snapshot boundary scoped to one Definition, including after a restart.
use super::Leaves;
use crate::{Cell, Error, error, value};
use ciborium::Value;
use serde::Serialize;

#[derive(Serialize)]
pub struct TrieRevision {
    revision: usize,
    nodes: usize,
    added: usize,
}

#[derive(Serialize)]
pub struct StateNode {
    id: u16,
    field: String,
    value: String,
    leaf_id: Option<u16>,
    children: bool,
    added: bool,
}

#[derive(Serialize)]
pub struct StateChildren {
    nodes: Vec<StateNode>,
    next: Option<u16>,
    null_terminals: std::collections::BTreeMap<String,u16>,
    leaf_id: Option<u16>,
}

impl Leaves<'_> {
    pub fn history(&self, bytes: &[u8]) -> Result<Vec<TrieRevision>, Error> {
        let file = self.directory(bytes)?;
        let def = self.trunk.definition(self.selected)?;
        let Some(root) = file.roots.iter().find(|r| r.definition == def.digest) else {
            return Ok(Vec::new());
        };
        Ok(root
            .blocks
            .iter()
            .enumerate()
            .rev()
            .map(|(i, b)| TrieRevision {
                revision: i + 1,
                nodes: b.start + b.count - 1,
                added: b.count,
            })
            .collect())
    }

    pub fn children(
        &self,
        bytes: &[u8],
        revision: usize,
        parent: u16,
        after: u16,
    ) -> Result<StateChildren, Error> {
        const PAGE: usize = 64;
        let file = self.directory(bytes)?;
        let def = self.trunk.definition(self.selected)?;
        let root = file.root(&def.digest)?;
        let block = revision
            .checked_sub(1)
            .and_then(|i| root.blocks.get(i))
            .ok_or_else(|| error("Unknown state trie revision"))?;
        let end = block.start + block.count;
        if usize::from(parent) >= end || usize::from(after) >= end {
            return Err(error("Leaf outside state trie revision"));
        }
        let tree = file.trie_at(def.clone(), revision)?;
        let mut nodes = Vec::new();
        let mut next = None;
        for (_, f, bytes, id) in tree
            .edges()
            .filter(|(p, _, _, id)| *p == parent && *id > after)
        {
            if nodes.len() == PAGE {
                next = nodes.last().map(|n: &StateNode| n.id);
                break;
            }
            let i = usize::from(f);
            let Cell::Value(v) = value::own(def.state_value(i, &bytes)?)? else {
                return Err(error("Missing state node value"));
            };
            let text = match v {
                Value::Text(v) => v,
                Value::Integer(v) => i128::from(v).to_string(),
                Value::Tag(2 | 3, _) => {
                    let (neg, n) = value::magnitude(&v)?;
                    format!("{}{n}", if neg { "-" } else { "" })
                }
                Value::Bytes(v) => v.iter().map(|b| format!("{b:02x}")).collect(),
                other => serde_json::to_string(&other).map_err(|e| error(e.to_string()))?,
            };
            nodes.push(StateNode {
                id,
                field: def.state_fields.fields.get(i).map(|f| f.path.clone()).unwrap_or_else(|| def.rx.definition().fields()[i].name.clone()),
                value: text,
                leaf_id: tree.terminal(id),
                children: tree.null_ends(id).next().is_some(),
                added: usize::from(id) >= block.start,
            });
        }
        for (p, _, _, _) in tree.edges() {
            if let Ok(i) = nodes.binary_search_by_key(&p, |n| n.id) {
                nodes[i].children = true;
            }
        }
        let null_terminals = tree.null_ends(parent).map(|(f,id)| {
            let i=usize::from(f);
            (def.state_fields.fields.get(i).map(|f| f.path.clone()).unwrap_or_else(||def.rx.definition().fields()[i].name.clone()),id)
        }).collect();
        Ok(StateChildren { nodes, next, null_terminals, leaf_id: tree.terminal(parent) })
    }
}
