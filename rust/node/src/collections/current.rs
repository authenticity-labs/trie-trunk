//! Read one current object per published UUID. Batch UUID postings by hour
//! so all objects on a page share the existing projection and PAC readers.
use super::*;

impl Node {
    pub(crate) fn current_table(
        &self,
        branches: &[u16],
        plan: &Value,
        context: &Value,
        check: impl Fn() -> Result<()>,
    ) -> Result<Value> {
        let trie = self.trie();
        let id = *branches.first().ok_or("Missing collection scope")?;
        let route = trie.route(id)?;
        let source = route.source()?;
        for &id in branches {
            let route = trie.route(id)?;
            if route.pods()?.is_none() || route.source()? != source {
                return Err("Expected one object collection".into());
            }
        }
        let defs = crate::sql::projection_definitions(&trie, branches)?;
        let [id] = defs.as_slice() else {
            return Err("Select a single object major version".into());
        };
        let definition = trie.registered().definition(*id)?;
        let mut plan = data_seeds::relational::dataset::prepare(plan, &definition.query_fields())?;
        let mut request = json!({"context":context});
        if let Some(predicate) = plan.as_object_mut().and_then(|p| p.remove("predicate")) {
            request["where"] = data_seeds::request::language_predicate(&predicate)?;
        }
        let mut reducer = data_seeds::relational::Reducer::new(&plan)?.context(data_seeds::request::context(&request)?).memory_budget(self.memory.clone());
        let projection = data_seeds::request::query(&request)?
            .select(reducer.selected_fields().collect::<std::collections::BTreeSet<_>>())
            .on_objects(definition)?;
        self.current_objects(
            &source,
            |row| {
                reducer.push_current(&projection, &row)?;
                Ok(())
            },
            check,
        )?;
        Ok(reducer.finish()?)
    }
    pub(crate) fn current_objects(
        &self,
        source: &str,
        mut visit: impl FnMut(data_seeds::Object) -> Result<()>,
        check: impl Fn() -> Result<()>,
    ) -> Result<()> {
        let _publication = self
            .object_publication
            .read()
            .map_err(|_| "Object publication poisoned")?;
        let collection = Collection::open(self, source)?;
        let Some(time) = collection.timeline(self)? else {
            return Ok(());
        };
        let head = time.header();
        let stem = collection
            .path
            .strip_suffix(".pods")
            .ok_or("Invalid object store")?;
        let index =
            Index::open(File::open(within(&self.root, &format!("{stem}.indx"))?)?)?.snapshot();
        if index
            .sources()
            .any(|(b, _, _)| b.generation != head.generation)
        {
            return Err("Object index generation differs from Time".into());
        }
        let mut after = None;
        loop {
            check()?;
            let mut ids = Vec::new();
            index.objects(
                after,
                (head.sealed - head.origin) / TIME_HOUR_MS,
                |id, count, _, _, _| {
                    ids.push((id, count));
                    ids.len() < 128
                },
            )?;
            if ids.is_empty() {
                return Ok(());
            }
            after = ids.last().map(|(id, _)| *id);
            let count: usize = ids
                .iter()
                .try_fold(0usize, |n, (_, c)| n.checked_add(usize::try_from(*c).ok()?))
                .ok_or("Object page size overflow")?;
            let _postings = self
                .memory
                .reserve(count.checked_mul(96).ok_or("Object page exceeds memory")?)?;
            let mut hours = Hours::new();
            for &(id, _) in &ids {
                for (binding, _, _) in index.sources() {
                    let mut next = None;
                    loop {
                        next = index.history_page(binding, id, next, |revision, address| {
                            let hour = head.origin + (address >> 32) * TIME_HOUR_MS;
                            if hour < head.sealed {
                                hours.entry(hour).or_default().push((
                                    uuid::Uuid::from_bytes(id),
                                    revision,
                                    address as u32 as usize,
                                    binding.minor,
                                ));
                            }
                        })?;
                        if next.is_none() {
                            break;
                        }
                    }
                }
            }
            let mut objects = BTreeMap::<
                _,
                BTreeMap<String, (u32, ciborium::Value, data_seeds::MemoryLease)>,
            >::new();
            collection.read(self, &time, hours, |id, rev, _, plan, def, row| {
                check()?;
                let object = objects.entry(id).or_default();
                for (name, value) in plan.values(def, row)? {
                    if object.get(&name).is_none_or(|(old, _, _)| rev > *old) {
                        let lease = self.memory.reserve(
                            128 + name.len() + data_seeds::relational::dataset::value_bytes(&value),
                        )?;
                        object.insert(name, (rev, value, lease));
                    }
                }
                Ok(())
            })?;
            for (_, object) in objects {
                visit(object.into_iter().map(|(n, (_, v, _))| (n, v)).collect())?;
            }
            if ids.len() < 128 {
                return Ok(());
            }
        }
    }
}
