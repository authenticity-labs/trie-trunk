//! Current UUID postings for object state fields. Positive keys address immutable
//! Definition/leaf edges. A scalar outside the learned vocabulary stays residual.
use super::{
    Collection,
    search::{Checkpoint, State},
};
use crate::{
    Node, Result,
    read::{bounded, within},
};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::PathBuf};

#[derive(Default)]
pub(super) struct Field {
    pub parent: String,
    pub child: Option<String>,
    pub edges: BTreeMap<i64, Value>,
    by_value: BTreeMap<String, i64>,
}
#[derive(Default)]
pub(super) struct Model(pub BTreeMap<String, Field>);

impl Model {
    pub fn load(collection: &Collection, node: &Node) -> Result<Self> {
        let mut model = Self::default();
        let mut files = BTreeMap::new();
        for &branch in &collection.branches {
            let route = collection.trie.route(branch)?;
            let path = route.leaf_path()?;
            if !node.root.join(&path).try_exists()? {
                continue;
            }
            if !files.contains_key(&path) {
                files.insert(
                    path.clone(),
                    bounded(&within(&node.root, &path)?, 16 << 20)?,
                );
            }
            let bytes = &files[&path];
            let scope = collection.trie.branches().select([branch]).leaves()?;
            let definition = collection.trie.registered().definition(route.definition)?;
            if !scope
                .directory(bytes)?
                .roots
                .iter()
                .any(|r| r.definition == definition.digest())
            {
                continue;
            }
            scope
                .read(bytes)?
                .visit_object_values(|id, path, parent, child, value| {
                    let value = crate::service::project(value)
                        .map_err(|e| data_seeds::Error::Definition(e.to_string()))?;
                    let field = model.0.entry(path.to_owned()).or_insert_with(|| Field {
                        parent: parent.into(),
                        child: child.map(str::to_owned),
                        ..Default::default()
                    });
                    let address = (i64::from(branch) << 16) | i64::from(id);
                    field.by_value.entry(value.to_string()).or_insert(address);
                    field.edges.insert(address, value);
                    Ok(())
                })?;
        }
        Ok(model)
    }
    pub fn signature(&self) -> Result<String> {
        Ok(serde_json::to_string(&self.0.keys().collect::<Vec<_>>())?)
    }
}

pub(super) struct StateIndex {
    pub db: Connection,
    pub model: std::sync::Arc<Model>,
}
impl StateIndex {
    pub fn open(
        collection: &Collection,
        node: &Node,
        model: std::sync::Arc<Model>,
        write: bool,
    ) -> Result<Option<Self>> {
        if model.0.is_empty() {
            return Ok(None);
        }
        let mut path = PathBuf::from(&collection.path);
        path.set_extension("search");
        let path = within(
            &node.root,
            path.to_str().ok_or("Invalid object index path")?,
        )?
        .join("state.sqlite");
        let db = if write {
            Connection::open(path)?
        } else {
            Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?
        };
        if write {
            db.execute_batch("CREATE TABLE IF NOT EXISTS metadata (stamp TEXT NOT NULL, paths TEXT NOT NULL);
              CREATE TABLE IF NOT EXISTS objects (oid INTEGER PRIMARY KEY, id TEXT UNIQUE NOT NULL, preview TEXT);
              CREATE TABLE IF NOT EXISTS postings (oid INTEGER NOT NULL, field TEXT NOT NULL, revision INTEGER NOT NULL, leaf INTEGER, residual TEXT, PRIMARY KEY(oid,field)) WITHOUT ROWID;
              CREATE INDEX IF NOT EXISTS by_leaf ON postings(field,leaf,oid) WHERE leaf IS NOT NULL;
              CREATE INDEX IF NOT EXISTS by_residual ON postings(field,residual,oid) WHERE residual IS NOT NULL;")?;
        }
        Ok(Some(Self { db, model }))
    }
    pub fn current(&self, stamp: &Checkpoint) -> Result<bool> {
        let saved = self
            .db
            .query_row("SELECT stamp,paths FROM metadata", [], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })
            .optional()?;
        Ok(saved == Some((serde_json::to_string(stamp)?, self.model.signature()?)))
    }
    pub fn clear(&self) -> Result<()> {
        self.db.execute_batch(
            "BEGIN; DELETE FROM postings; DELETE FROM objects; DELETE FROM metadata; COMMIT;",
        )?;
        Ok(())
    }
    pub fn finish(&self, stamp: &Checkpoint) -> Result<()> {
        self.db.execute("DELETE FROM metadata", [])?;
        self.db.execute(
            "INSERT INTO metadata VALUES (?,?)",
            params![serde_json::to_string(stamp)?, self.model.signature()?],
        )?;
        self.db.execute_batch("COMMIT")?;
        Ok(())
    }

    /// Split sparse updates before any value reaches a Tantivy document. A
    /// supplied parent replaces its whole record. An omitted parent changes nothing.
    pub fn split(&self, id: &str, delta: &mut State) -> Result<()> {
        self.db
            .prepare_cached("INSERT OR IGNORE INTO objects(id) VALUES (?)")?
            .execute([id])?;
        let oid: i64 = self
            .db
            .prepare_cached("SELECT oid FROM objects WHERE id=?")?
            .query_row([id], |r| r.get(0))?;
        let mut save=self.db.prepare_cached("INSERT INTO postings(oid,field,revision,leaf,residual) VALUES (?,?,?,?,?) ON CONFLICT(oid,field) DO UPDATE SET revision=excluded.revision,leaf=excluded.leaf,residual=excluded.residual WHERE excluded.revision>postings.revision")?;
        for (name, field) in &self.model.0 {
            let Some((revision, parent)) = delta.get_mut(&field.parent) else {
                continue;
            };
            let value = match &field.child {
                Some(child) => parent.as_object_mut().and_then(|m| m.remove(child)),
                None => Some(std::mem::take(parent)),
            };
            let scalar = value.filter(|v| !v.is_null());
            let key = scalar.as_ref().map(Value::to_string);
            let leaf = key.as_ref().and_then(|k| field.by_value.get(k)).copied();
            save.execute(params![
                oid,
                name,
                *revision,
                leaf,
                key.filter(|_| leaf.is_none())
            ])?;
            if field.child.is_none() {
                delta.remove(&field.parent);
            }
        }
        Ok(())
    }
    pub fn preview(&self, id: &str, remaining: &State) -> Result<()> {
        let mut top = remaining
            .iter()
            .map(|(k, (_, v))| (k.clone(), v.clone()))
            .collect::<BTreeMap<_, _>>();
        let mut q = self
            .db
            .prepare_cached("SELECT field,leaf,residual FROM postings WHERE oid=(SELECT oid FROM objects WHERE id=?)")?;
        let mut rows = q.query([id])?;
        while let Some(row) = rows.next()? {
            let name = row.get_ref(0)?.as_str()?;
            let field = &self.model.0[name];
            if field.child.is_some() {
                continue;
            }
            let leaf: Option<i64> = row.get(1)?;
            let value = if let Some(address) = leaf {
                field
                    .edges
                    .get(&address)
                    .ok_or("Unknown object state address")?
                    .clone()
            } else {
                row.get::<_, Option<String>>(2)?
                    .map(|s| serde_json::from_str(&s))
                    .transpose()?
                    .unwrap_or(Value::Null)
            };
            top.insert(field.parent.clone(), value);
        }
        let preview = super::search::preview(top.iter().map(|(n, v)| (n.as_str(), v)));
        self.db
            .prepare_cached("UPDATE objects SET preview=?2 WHERE id=?1")?
            .execute(params![id, serde_json::to_string(&preview)?])?;
        Ok(())
    }
    pub fn display(&self, id: &str) -> Result<Value> {
        let s: String = self
            .db
            .prepare_cached("SELECT preview FROM objects WHERE id=?")?
            .query_row([id], |r| r.get(0))?;
        Ok(json!({"id":id,"fields":serde_json::from_str::<Value>(&s)?}))
    }
}
