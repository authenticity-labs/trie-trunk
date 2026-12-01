//! A derived, collection-scoped search index. The commit payload identifies the
//! published time window covered by the documents in that same Tantivy commit.
use super::{
    Collection, RevisionFields,
    state_index::{Model, StateIndex},
    state_query,
};
use crate::{
    Node, Result,
    read::{bounded, within},
    registration::invalid,
};
use data_seeds::{SeedPackSnapshot, TimeTrie};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashSet},
    fs,
    sync::Arc,
};
use tantivy::{
    Index, TantivyDocument, Term,
    collector::TopDocs,
    directory::MmapDirectory,
    query::{QueryParser, TermQuery},
    schema::{Field, IndexRecordOption, OwnedValue, STORED, STRING, Schema, TEXT, Value as _},
};

pub(super) type State = BTreeMap<String, (u32, Value)>;
pub(super) type Checkpoint = ([u8; 16], u64, u64);

pub(crate) struct PublishedSearch {
    source: String,
    registry: u64,
    collection: Collection,
    mark: Checkpoint,
    model: Arc<Model>,
    text: std::sync::Mutex<Option<Arc<PublishedText>>>,
}

struct PublishedText {
    fields: Fields,
    parser: QueryParser,
    searcher: tantivy::Searcher,
}

impl PublishedSearch {
    fn text(&self, node: &Node) -> Result<Arc<PublishedText>> {
        let mut cached = self.text.lock().map_err(|_| "Object text cache poisoned")?;
        if let Some(text) = &*cached {
            return Ok(text.clone());
        }
        let fields = Fields::new();
        let index = self.collection.search_index(node, &fields, false)?;
        if index.load_metas()?.payload.as_deref() != Some(&serde_json::to_string(&self.mark)?) {
            return Err("Object search publication is incomplete".into());
        }
        let parser = QueryParser::for_index(&index, vec![fields.text, fields.fields]);
        let text = Arc::new(PublishedText {
            fields,
            parser,
            searcher: index.reader()?.searcher(),
        });
        *cached = Some(text.clone());
        Ok(text)
    }
}

struct Fields {
    schema: Schema,
    id: Field,
    fields: Field,
    state: Field,
    text: Field,
}
impl Fields {
    fn new() -> Self {
        let mut builder = Schema::builder();
        let id = builder.add_text_field("id", STRING | STORED);
        let options = TEXT.clone().set_indexing_options(
            TEXT.get_indexing_options().unwrap().clone().set_tokenizer(super::analyzer::NAME),
        );
        let fields = builder.add_json_field("fields", options.clone());
        let text = builder.add_text_field("_text", options);
        let state = builder.add_bytes_field("state", STORED);
        Self {
            schema: builder.build(),
            id,
            fields,
            state,
            text,
        }
    }
    fn previous(&self, searcher: &tantivy::Searcher, key: &Term) -> Result<State> {
        let query = TermQuery::new(key.clone(), IndexRecordOption::Basic);
        let hits = searcher.search(&query, &TopDocs::with_limit(1))?;
        let Some((_, address)) = hits.first() else {
            return Ok(State::new());
        };
        let doc: TantivyDocument = searcher.doc(*address)?;
        self.state(&doc)
    }
    fn state(&self, doc: &TantivyDocument) -> Result<State> {
        let raw = doc
            .get_first(self.state)
            .and_then(|v| v.as_bytes())
            .ok_or("Missing indexed object state")?;
        Ok(serde_json::from_slice(raw)?)
    }
    fn replace(
        &self,
        writer: &tantivy::IndexWriter,
        uuid: &str,
        key: Term,
        state: State,
    ) -> Result<()> {
        let mut doc = TantivyDocument::default();
        doc.add_text(self.id, uuid);
        doc.add_bytes(self.state, &serde_json::to_vec(&state)?);
        for (_, value) in state.values() {
            index_text(&mut doc, self.text, value);
        }
        doc.add_object(
            self.fields,
            state
                .into_iter()
                .filter(|(_, (_, v))| !v.is_null())
                .map(|(name, (_, value))| (name, OwnedValue::from(value)))
                .collect(),
        );
        writer.delete_term(key);
        writer.add_document(doc)?;
        Ok(())
    }
}

fn index_text(doc: &mut TantivyDocument, field: Field, value: &Value) {
    match value {
        Value::String(s) => doc.add_text(field, s),
        Value::Bool(_) | Value::Number(_) => doc.add_text(field, value.to_string()),
        Value::Array(items) => items.iter().for_each(|item| index_text(doc, field, item)),
        Value::Object(map) => {
            for (key, item) in map {
                if key != "$bytes" {
                    index_text(doc, field, item);
                }
            }
        }
        Value::Null => {}
    }
}

// Omitted fields retain their most recent supplied value. Keep the revision
// even for a null so replaying a lower revision cannot resurrect a cleared field.
fn apply(
    state: &mut State,
    revision: u32,
    fields: impl Iterator<Item = (String, ciborium::Value)>,
) -> Result<()> {
    for (name, value) in fields {
        if state.get(&name).is_none_or(|(last, _)| *last < revision) {
            state.insert(name, (revision, crate::service::project(value)?));
        }
    }
    Ok(())
}

fn index_pack(
    pack: &SeedPackSnapshot,
    mut row_at: impl FnMut(usize) -> Result<data_seeds::Object>,
    fields: &Fields,
    index: &Index,
    writer: &tantivy::IndexWriter,
    native: Option<&StateIndex>,
) -> Result<()> {
    let reader = index.reader()?;
    let searcher = reader.searcher();
    let mut updates = BTreeMap::<uuid::Uuid, State>::new();
    let mut plans = BTreeMap::new();
    for ordinal in 0..pack.len() {
        let def = pack.definition_at(ordinal)?;
        let row = row_at(ordinal)?;
        let plan = match plans.entry(def.digest().to_vec()) {
            std::collections::btree_map::Entry::Occupied(e) => e.into_mut(),
            std::collections::btree_map::Entry::Vacant(e) => {
                e.insert(RevisionFields::new(def, String::new(), def.version().1, 0)?)
            }
        };
        let revision = row
            .iter()
            .find(|(n, _)| n == &plan.revision)
            .and_then(|(_, v)| v.as_integer())
            .and_then(|v| u32::try_from(v).ok())
            .ok_or("Invalid indexed revision")?;
        let values=plan.values(&def,row)?;
        let id = values
            .iter()
            .find(|(n, _)| n == &plan.object)
            .and_then(|(_, v)| v.as_bytes())
            .ok_or("Missing indexed UUID")?;
        let uuid = uuid::Uuid::from_slice(id)?;
        apply(
            updates.entry(uuid).or_default(),
            revision,
            values.into_iter().filter(|(n, _)| n != &plan.object),
        )?;
    }
    for (uuid, mut delta) in updates {
        let id = uuid.to_string();
        if let Some(native) = native {
            native.split(&id, &mut delta)?;
        }
        let key = Term::from_field_text(fields.id, &id);
        let mut state = fields.previous(&searcher, &key)?;
        for (name, (revision, value)) in delta {
            if state.get(&name).is_none_or(|(last, _)| *last < revision) {
                state.insert(name, (revision, value));
            }
        }
        if let Some(native) = native {
            native.preview(&id, &state)?;
        }
        fields.replace(writer, &id, key, state)?;
    }
    Ok(())
}

impl Collection {
    pub(super) fn timeline(&self, node: &Node) -> Result<Option<TimeTrie>> {
        let clock = self
            .path
            .strip_suffix(".pods")
            .ok_or("Invalid object path")?
            .to_owned()
            + ".time";
        if !node.root.join(&clock).try_exists()? {
            return Ok(None);
        }
        Ok(Some(TimeTrie::open(Arc::new(bounded(
            &within(&node.root, &clock)?,
            16 << 20,
        )?))?))
    }
    fn search_index(&self, node: &Node, fields: &Fields, create: bool) -> Result<Index> {
        let name = format!(
            "{}.search",
            self.path
                .strip_suffix(".pods")
                .ok_or("Invalid object path")?
        );
        if create {
            let parent = std::path::Path::new(&name)
                .parent()
                .and_then(|p| p.to_str())
                .ok_or("Invalid collection directory")?;
            within(&node.root, parent)?;
            fs::create_dir_all(node.root.join(&name))?;
        }
        let dir = MmapDirectory::open(within(&node.root, &name)?)?;
        let index = if create && !Index::exists(&dir)? {
            Index::open_or_create(dir, fields.schema.clone())?
        } else {
            Index::open(dir)?
        };
        if index.schema() != fields.schema {
            return Err(invalid(format!(
                "Collection search index {name} has an incompatible schema. Rebuild it from {}.",
                self.path
            )).into());
        }
        index.tokenizers().register(super::analyzer::NAME, super::analyzer::analyzer());
        Ok(index)
    }
    fn sync_search(&self, node: &Node, published: Option<(u64, &[u8])>) -> Result<()> {
        let Some(time) = self.timeline(node)? else {
            return Ok(());
        };
        let head = time.header();
        let Some(occupied) = time.occupied()? else {
            return Ok(());
        };
        let fields = Fields::new();
        let index = self.search_index(node, &fields, true)?;
        let stamp = index
            .load_metas()?
            .payload
            .map(|s| serde_json::from_str::<Checkpoint>(&s))
            .transpose()?;
        let native = StateIndex::open(self, node, Arc::new(Model::load(self, node)?), true)?;
        let consistent = match (&native, &stamp) {
            (Some(s), Some(c)) => s.current(c)?,
            (Some(_), None) => false,
            _ => true,
        };
        let target = (head.generation, head.first, occupied.end);
        if consistent && stamp == Some(target) {
            return Ok(());
        }
        let mut writer = index.writer_with_num_threads(1, 16_000_000)?;
        let start = match stamp {
            Some((generation, first, sealed))
                if consistent
                    && generation == head.generation
                    && first == head.first
                    && (first..=occupied.end).contains(&sealed) =>
            {
                sealed
            }
            _ => {
                if let Some(s) = &native {
                    s.clear()?;
                }
                writer.delete_all_documents()?;
                writer.commit()?;
                occupied.start
            }
        };
        let mut leaves = Vec::new();
        for leaf in time.range(start, occupied.end)? {
            let leaf = leaf?;
            if leaf.count > 0 {
                leaves.push(leaf);
            }
        }
        let (reader, _footer) = self.reader(node, leaves.iter().map(|l| l.beds).collect())?;
        let mut projections = super::projection::Reader::new(self, node);
        let mut recovered = None;
        for (i, leaf) in leaves.iter().enumerate() {
            let pack = reader.pack(i)?;
            let hour_index = projections.index(&pack, *leaf, 0..pack.len())?;
            let keys = published
                .filter(|(h, _)| *h == leaf.hour)
                .map(|(_, keys)| keys);
            if hour_index.is_some() && keys.is_none() && recovered.is_none() {
                let path = self
                    .path
                    .strip_suffix(".pods")
                    .ok_or("Invalid object store")?
                    .to_owned()
                    + ".indx";
                let postings = trunk_uuid_index::collection::Index::open(std::fs::File::open(
                    within(&node.root, &path)?,
                )?)?
                .snapshot();
                let mut map = std::collections::HashMap::new();
                for (binding, _, _) in postings.sources() {
                    if binding.generation != head.generation {
                        return Err("Mismatched object index generation".into());
                    }
                    postings.each(binding, |id, revision, address| {
                        let hour = head.origin + (address >> 32) * data_seeds::TIME_HOUR_MS;
                        if (start..occupied.end).contains(&hour) {
                            map.insert(address, (id, revision));
                        }
                        Ok(())
                    })?;
                }
                recovered = Some(map);
            }
            if let Some(s) = &native {
                s.db.execute_batch("BEGIN")?;
            }
            index_pack(
                &pack,
                |ordinal| {
                    if hour_index.is_none() {
                        return Ok(pack.revision_object(ordinal)?.1);
                    }
                    let (uuid, revision) = if let Some(keys) = keys {
                        super::writer::Pods::checkpoint_key(keys, ordinal)?
                    } else {
                        let address = ((leaf.hour - head.origin) / data_seeds::TIME_HOUR_MS) << 32
                            | (ordinal + 1) as u64;
                        *recovered
                            .as_ref()
                            .and_then(|map| map.get(&address))
                            .ok_or("Missing indexed object posting")?
                    };
                    projections.row(&pack, hour_index.as_ref(), ordinal, uuid, revision)
                },
                &fields,
                &index,
                &writer,
                native.as_ref(),
            )?;
            let mut commit = writer.prepare_commit()?;
            let end = if i + 1 == leaves.len() {
                occupied.end
            } else {
                leaf.hour + data_seeds::TIME_HOUR_MS
            };
            let mark = (head.generation, head.first, end);
            if let Some(s) = &native {
                s.finish(&mark)?;
            }
            commit.set_payload(&serde_json::to_string(&mark)?);
            commit.commit()?;
        }
        writer.wait_merging_threads()?;
        Ok(())
    }
}

impl Node {
    pub(crate) fn index_existing_collections(&self) -> Result<()> {
        let trie = self.trie();
        let mut seen = HashSet::new();
        for resource in trie.definitions()?.resources() {
            let route = trie.route(resource.branch)?;
            if let Some(path) = route.pods()?
                && seen.insert(path)
            {
                self.index_published_collection(resource.branch)?;
            }
        }
        Ok(())
    }
    pub(crate) fn index_published_collection(&self, branch: u16) -> Result<()> {
        let source = self.trie().route(branch)?.source()?;
        Collection::open(self, &source)?.sync_search(self, None)
    }

    pub(crate) fn index_collection_hour(&self, branch: u16, hour: u64, keys: &[u8]) -> Result<()> {
        let source = self.trie().route(branch)?.source()?;
        Collection::open(self, &source)?.sync_search(self, Some((hour, keys)))
    }

    /// Keep the most recently queried collection's immutable routing and leaf
    /// dictionary. Object publication invalidates it under the writer lock.
    fn published_search(&self, source: &str) -> Result<Option<Arc<PublishedSearch>>> {
        let registry = self
            .registry_generation
            .load(std::sync::atomic::Ordering::Acquire);
        let mut cached = self
            .collection_search
            .lock()
            .map_err(|_| "Object search cache poisoned")?;
        if let Some(hit) = cached
            .as_ref()
            .filter(|s| s.source == source && s.registry == registry)
        {
            return Ok(Some(hit.clone()));
        }
        let collection = Collection::open(self, source)?;
        let Some(time) = collection.timeline(self)? else {
            return Ok(None);
        };
        let Some(occupied) = time.occupied()? else {
            return Ok(None);
        };
        let head = time.header();
        let snapshot = Arc::new(PublishedSearch {
            source: source.into(),
            registry,
            text: Default::default(),
            model: Arc::new(Model::load(&collection, self)?),
            mark: (head.generation, head.first, occupied.end),
            collection,
        });
        *cached = Some(snapshot.clone());
        Ok(Some(snapshot))
    }

    /// Search a published collection by indexed field and return UUIDs for history lookup.
    pub fn find_objects(&self, source: &str, query: &str) -> Result<Value> {
        if query.trim().is_empty() || query.len() > 1024 {
            return Err(invalid("Expected an object search of 1–1024 bytes").into());
        }
        let _guard = self
            .object_publication
            .read()
            .map_err(|_| "Object publication poisoned")?;
        let Some(snapshot) = self.published_search(source)? else {
            return Ok(json!({"ids":[],"rows":[],"hasMore":false}));
        };
        let collection = &snapshot.collection;
        let mark = snapshot.mark;
        let native = StateIndex::open(collection, self, snapshot.model.clone(), false)?;
        let mut filter = None;
        let mut text = None;
        if let Some(state) = &native {
            if !state.current(&mark)? {
                return Err("Object state publication is incomplete".into());
            }
            let ast = tantivy::query_grammar::parse_query(query)
                .map_err(|_| invalid("Invalid object query"))?;
            match state_query::plan(state, ast)? {
                state_query::Plan::State(s) => return s.page(state),
                state_query::Plan::Text(ast) => text = Some(ast),
                state_query::Plan::Conjunction(selection, ast) => {
                    filter = Some(selection);
                    text = Some(ast);
                }
            }
        }
        let published = snapshot.text(self)?;
        let PublishedText {
            fields,
            parser,
            searcher,
        } = published.as_ref();
        let q = match text {
            Some(ref ast) => parser.build_query_from_user_input_ast(ast.clone()),
            None => parser.parse_query(query),
        }
        .map_err(|e| invalid(e.to_string()))?;
        let mut ids = Vec::new();
        let mut rows = Vec::new();
        let mut hits = searcher.search(&q, &TopDocs::with_limit(101))?;
        if let (Some(selection), Some(state), Some(ast)) = (filter, native.as_ref(), text) {
            if hits.len() < 101 {
                // Every text hit fits on one page. Probe those UUIDs directly.
                let mut matched = Vec::new();
                for hit in hits {
                    let doc: TantivyDocument = searcher.doc(hit.1)?;
                    let id = doc
                        .get_first(fields.id)
                        .and_then(|v| v.as_str())
                        .ok_or("Missing object UUID")?;
                    if selection.contains(state, id)? {
                        matched.push(hit);
                    }
                }
                hits = matched;
            } else {
                let combined = state_query::Plan::Conjunction(selection, ast).into_ast(state)?;
                let query = parser
                    .build_query_from_user_input_ast(combined)
                    .map_err(|e| invalid(e.to_string()))?;
                hits = searcher.search(&query, &TopDocs::with_limit(101))?;
            }
        }
        let more = hits.len() > 100;
        for (_, address) in hits.into_iter().take(100) {
            let doc: TantivyDocument = searcher.doc(address)?;
            let id = doc
                .get_first(fields.id)
                .and_then(|v| v.as_str())
                .ok_or("Missing object UUID")?;
            ids.push(id.to_owned());
            if let Some(s) = &native {
                rows.push(s.display(id)?);
            } else {
                let stored = fields.state(&doc)?;
                rows.push(
                    json!({"id":id,"fields":preview(stored.iter().map(|(n,(_,v))|(n.as_str(),v)))}),
                );
            }
        }
        Ok(json!({"ids":ids,"rows":rows,"hasMore":more}))
    }
}

pub(super) fn preview<'a>(values: impl Iterator<Item = (&'a str, &'a Value)>) -> Vec<Value> {
    super::preview_scalars(values.filter_map(|(name, value)| {
        Some((
            name,
            match value {
                Value::String(s) if !s.is_empty() => (true, s.clone()),
                Value::Number(_) | Value::Bool(_) => (false, value.to_string()),
                _ => return None,
            },
        ))
    }))
}
