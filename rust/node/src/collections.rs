//! Published object revisions use the UUID index and the existing hour directory.
pub(crate) mod writer;
mod analyzer;
mod search;
pub(crate) use search::PublishedSearch;
mod state_index;
mod state_query;
mod projection;
mod current;
use crate::{
    Node, Result,
    read::{bounded, within},
    registration::invalid,
};
use data_seeds::{TIME_HOUR_MS, TimeTrie, reader::Selection, writer::NativeFiles};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap},
    fs::File,
    sync::Arc,
};
use trunk_uuid_index::collection::Index;

struct RevisionFields {
    digest: String,
    minor: u32,
    branch: u16,
    object: String,
    revision: String,
    time: String,
}
impl RevisionFields {
    fn values(&self,def:&data_seeds::SeedDefinition,row:data_seeds::Object)->Result<data_seeds::Object>{
        Ok(if def.change_key().is_some() {
            let map = row
                .into_iter()
                .find(|(k, _)| k == data_seeds::registration::revision::PAYLOAD)
                .and_then(|(_, v)| v.into_map().ok())
                .ok_or("Missing object revision payload")?;
            map.into_iter()
                .map(|(k, v)| Ok((k.into_text().map_err(|_| "Invalid object field name")?, v)))
                .collect::<Result<Vec<_>>>()?
        } else {
            row.into_iter()
                .filter(|(name, _)| {
                    name != &self.revision
                        && name != &self.time
                        && !def
                            .prescription()
                            .definition()
                            .fields()
                            .iter()
                            .enumerate()
                            .any(|(i, f)| {
                                f.name == *name
                                    && def
                                        .annotations(i)
                                        .unwrap_or_default()
                                        .iter()
                                        .any(|tag| tag == "@event")
                            })
                })
                .collect()
        })
    }
    fn new(
        definition: &data_seeds::SeedDefinition,
        digest: String,
        minor: u32,
        branch: u16,
    ) -> Result<Self> {
        let fields = definition.prescription().definition().fields();
        let name = |role: &str| -> Result<String> {
            let mut matches = fields.iter().enumerate().filter(|(i, _)| {
                definition
                    .annotations(*i)
                    .unwrap_or_default()
                    .iter()
                    .any(|tag| tag == role || (role == "@time" && tag == "@time(ms)"))
            });
            let field = matches
                .next()
                .ok_or_else(|| format!("Missing revision field {role}"))?;
            if matches.next().is_some() {
                return Err(format!("Ambiguous revision field {role}").into());
            }
            Ok(field.1.name.clone())
        };
        Ok(Self {
            digest,
            minor,
            branch,
            object: match definition.change_key() {
                Some(key) => key.to_owned(),
                None => name("@object")?,
            },
            revision: name("@revision")?,
            time: name("@time")?,
        })
    }
}

impl Node {
    pub fn history(
        &self,
        source: &str,
        id: &str,
        from: u64,
        to: u64,
        state_only: bool,
    ) -> Result<Value> {
        let uuid = uuid::Uuid::parse_str(id).map_err(|_| invalid("Invalid object UUID"))?;
        if from >= to {
            return Err(invalid("Invalid history window").into());
        }
        let _publication = self
            .object_publication
            .read()
            .map_err(|_| "Object publication poisoned")?;
        let collection = Collection::open(self, source)?;
        let path = &collection.path;
        let stem = path.strip_suffix(".pods").ok_or("Invalid PODS path")?;
        let index_file = format!("{stem}.indx");
        let time_file = format!("{stem}.time");
        let mut token = Sha256::new();
        token.update(source.as_bytes());
        token.update(uuid.as_bytes());
        let mut rows = BTreeMap::new();
        let mut definitions = HashMap::new();
        if self.root.join(&index_file).try_exists()? {
            let snapshot = Index::open(File::open(within(&self.root, &index_file)?)?)?.snapshot();
            let time = TimeTrie::open(Arc::new(bounded(
                &within(&self.root, &time_file)?,
                16 << 20,
            )?))?;
            token.update(time.header().generation);
            token.update(snapshot.sequence().to_le_bytes());
            if !state_only {
                let mut hours = Hours::new();
                let mut count = 0;
                for (binding, _, _) in snapshot.sources() {
                    if binding.generation != time.header().generation {
                        return Err("Object index generation differs from Time".into());
                    }
                    let mut next = None;
                    loop {
                        next = snapshot.history_page(
                            binding,
                            *uuid.as_bytes(),
                            next,
                            |revision, address| {
                                let hour = time.header().origin + (address >> 32) * TIME_HOUR_MS;
                                if hour < time.header().sealed
                                    && hour < to
                                    && from < hour + TIME_HOUR_MS
                                {
                                    hours.entry(hour).or_default().push((
                                        uuid,
                                        revision,
                                        address as u32 as usize,
                                        binding.minor,
                                    ));
                                    count += 1;
                                }
                            },
                        )?;
                        if count > 65536 {
                            return Err("Too many revisions in this history window".into());
                        }
                        if next.is_none() {
                            break;
                        }
                    }
                }
                let mut size = 0;
                collection.read(self,&time,hours,|_,revision,timestamp,plan,definition,object| {
                    if (from..to).contains(&timestamp) {
                        definitions.entry(plan.digest.clone()).or_insert_with(||definition.field_descriptions());
                        let values = crate::service::result_row(object, &mut size)?;
                        if rows.insert(revision,json!({"revision":revision,"definition":plan.digest,"stream":plan.branch,"values":values})).is_some() {
                            return Err("Duplicate indexed revision".into());
                        }
                    }
                    Ok(())
                })?;
            }
        } else if self.root.join(path).try_exists()? || self.root.join(time_file).try_exists()? {
            return Err("Missing published object index".into());
        }
        Ok(
            json!({"source":source,"id":uuid.to_string(),"token":crate::presentation::hex(&token.finalize()),
            "definitions":definitions,"rows":rows.into_values().collect::<Vec<_>>() }),
        )
    }
}

pub(crate) type Counts = HashMap<String, (([u8; 16], u64), (u64, u64))>;

type Hours = BTreeMap<u64, Vec<(uuid::Uuid, u32, usize, u32)>>;

struct Collection {
    trie: data_seeds::registration::Snapshot,
    path: String,
    branches: Vec<u16>,
    types: HashMap<String, (u32, u16)>,
}

impl Collection {
    fn open(node: &Node, source: &str) -> Result<Self> {
        let trie = node.trie();
        let mut branches = Vec::new();
        let mut types = HashMap::new();
        let mut file = None;
        for entry in trie.definitions()?.resources() {
            let route = trie.route(entry.branch)?;
            if route.source()? != source {
                continue;
            }
            let Some(path) = route.pods()? else { continue };
            if file.as_ref().is_some_and(|previous| previous != &path) {
                return Err("History spans different object stores".into());
            }
            file = Some(path);
            types.insert(route.digest.clone(), (route.minor, entry.branch));
            branches.push(entry.branch);
        }
        let path = file.ok_or_else(|| invalid("Unknown object collection"))?;
        Ok(Self {
            trie,
            path,
            branches,
            types,
        })
    }
    fn reader(&self, node: &Node, addresses: Vec<u64>) -> Result<(data_seeds::reader::Reader,data_seeds::MemoryLease)> {
        let mut scope = self
            .trie
            .branches()
            .select(self.branches.iter().copied())
            .pods()?;
        let pods = File::open(within(&node.root, &self.path)?)?;
        let (footer, length, lease) = crate::publication::footer(&pods, &node.memory)?;
        scope.box_footer(footer, length)?;
        Ok((scope.reader(
            Arc::new(NativeFiles(HashMap::from([(1, pods)]))),
            Selection {
                file: 1,
                length,
                addresses,
            },
            32 << 20,
            node.memory.clone(),
        )?, lease))
    }
    fn read(
        &self,
        node: &Node,
        time: &TimeTrie,
        hours: Hours,
        mut visit: impl FnMut(
            uuid::Uuid,
            u32,
            u64,
            &RevisionFields,
            &data_seeds::SeedDefinition,
            data_seeds::Object,
        ) -> Result<()>,
    ) -> Result<()> {
        if hours.is_empty() {
            return Ok(());
        }
        let addresses = hours
            .keys()
            .map(|&hour| {
                time.leaf(hour)?
                    .filter(|leaf| leaf.count > 0)
                    .map(|leaf| leaf.beds)
                    .ok_or_else(|| {
                        data_seeds::Error::Definition("Missing indexed object hour".into())
                    })
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let (reader,_footer) = self.reader(node, addresses)?;
        let mut plans = HashMap::<Vec<u8>, RevisionFields>::new();
        let mut projections=projection::Reader::new(self,node);
        for (i, (hour, posts)) in hours.into_iter().enumerate() {
            let pack = reader.pack(i)?;
            let mut ordinals = posts.iter().map(|p| p.2);
            let first = ordinals.next().ok_or("Empty object posting range")?;
            let (min, max) = ordinals.fold((first, first), |(lo, hi), row| (lo.min(row), hi.max(row)));
            let range = min.checked_sub(1).ok_or("Invalid object record address")?..max;
            let index = projections.index(&pack, time.leaf(hour)?.ok_or("Missing hour")?, range)?;
            for (uuid, revision, record, minor) in posts {
                let ordinal = record
                    .checked_sub(1)
                    .ok_or("Invalid object record address")?;
                let definition=pack.definition_at(ordinal)?;
                let object=projections.row(&pack,index.as_ref(),ordinal,*uuid.as_bytes(),revision)?;
                let plan = match plans.get(definition.digest()) {
                    Some(plan) => plan,
                    None => {
                        let digest = crate::presentation::hex(definition.digest());
                        let &(minor, branch) =
                            self.types.get(&digest).ok_or("Unknown object Definition")?;
                        let fields = RevisionFields::new(definition, digest, minor, branch)?;
                        plans.entry(definition.digest().to_vec()).or_insert(fields)
                    }
                };
                if plan.minor != minor {
                    return Err("Object posting Definition mismatch".into());
                }
                let value = |name: &str| object.iter().find(|(key, _)| key == name).map(|(_, v)| v);
                let object_id = if definition.change_key().is_some() {
                    value(data_seeds::registration::revision::PAYLOAD)
                        .and_then(|v| v.as_map())
                        .and_then(|m| {
                            m.iter()
                                .find(|(k, _)| k.as_text() == Some(plan.object.as_str()))
                                .map(|(_, v)| v)
                        })
                } else {
                    value(&plan.object)
                };
                if object_id.and_then(|v| v.as_bytes()).map(Vec::as_slice)
                    != Some(uuid.as_bytes().as_slice())
                    || value(&plan.revision)
                        .and_then(|v| v.as_integer())
                        .map(i128::from)
                        != Some(i128::from(revision))
                {
                    return Err("Object posting does not match the addressed revision".into());
                }
                let timestamp = value(&plan.time)
                    .and_then(|v| v.as_integer())
                    .and_then(|n| u64::try_from(n).ok())
                    .ok_or("Missing revision time")?;
                if timestamp / TIME_HOUR_MS != hour / TIME_HOUR_MS {
                    return Err("Object posting hour mismatch".into());
                }
                visit(uuid, revision, timestamp, plan, &definition, object)?;
            }
        }
        Ok(())
    }
}

impl Node {
    /// Summary requests only walk the UUID index. Browsing reads one addressed
    /// revision for each object on the requested page, grouped by published PAC.
    pub fn browse(&self, source: &str, after: Option<&str>, summary: bool) -> Result<Value> {
        const PAGE: usize = 20;
        let after = after
            .map(uuid::Uuid::parse_str)
            .transpose()
            .map_err(|_| invalid("Invalid object cursor"))?;
        if summary && after.is_some() {
            return Err(invalid("Unexpected summary cursor").into());
        }
        let _publication = self
            .object_publication
            .read()
            .map_err(|_| "Object publication poisoned")?;
        let collection = Collection::open(self, source)?;
        let stem = collection
            .path
            .strip_suffix(".pods")
            .ok_or("Invalid PODS path")?;
        let branch=collection.branches.iter().max_by_key(|b| collection.trie.route(**b).map(|r|(r.major,r.minor)).ok()).copied();
        let inode = format!("{stem}.indx");
        let clock = format!("{stem}.time");
        let mut objects = 0u64;
        let mut revisions = 0u64;
        let mut bytes = 0;
        let mut rows = BTreeMap::new();
        let mut next = None;
        if self.root.join(&clock).try_exists()? {
            let time = TimeTrie::open(Arc::new(bounded(&within(&self.root, &clock)?, 16 << 20)?))?;
            let head = time.header();
            bytes = within(&self.root, &collection.path)?.metadata()?.len();
            let publication = (head.generation, head.sealed);
            if summary {
                let counts = self
                    .collection_counts
                    .lock()
                    .map_err(|_| "Collection counts poisoned")?;
                if let Some(&(stamp, (n, r))) = counts.get(&collection.path) {
                    if stamp == publication {
                        return Ok(json!({"objects":n,"revisions":r,"bytes":bytes,"branch":branch}));
                    }
                }
            }
            let snapshot = Index::open(File::open(within(&self.root, &inode)?)?)?.snapshot();
            if snapshot
                .sources()
                .any(|(k, _, _)| k.generation != head.generation)
            {
                return Err("Object index generation differs from Time".into());
            }
            let mut hours = Hours::new();
            snapshot.objects(
                after.map(|u| *u.as_bytes()),
                (head.sealed - head.origin) / TIME_HOUR_MS,
                |key, n, revision, address, binding| {
                    if !summary && rows.len() == PAGE {
                        next = rows.last_key_value().map(|(k, _)| *k);
                        return false;
                    }
                    objects += 1;
                    revisions += n;
                    if !summary {
                        let id = uuid::Uuid::from_bytes(key);
                        rows.insert(
                            id,
                            json!({"id":id.to_string(),"revisions":n,"revision":revision}),
                        );
                        let hour = head.origin + (address >> 32) * TIME_HOUR_MS;
                        hours.entry(hour).or_default().push((
                            id,
                            revision,
                            address as u32 as usize,
                            binding.minor,
                        ));
                    }
                    true
                },
            )?;
            if summary {
                self.collection_counts
                    .lock()
                    .map_err(|_| "Collection counts poisoned")?
                    .insert(collection.path.clone(), (publication, (objects, revisions)));
            }
            collection.read(
                self,
                &time,
                hours,
                |id, _, timestamp, plan, definition, object| {
                    let row = rows.get_mut(&id).ok_or("Unexpected object on page")?;
                    let fields: Vec<_> = if definition.change_key().is_some() {
                        object
                            .iter()
                            .find(|(k, _)| k == data_seeds::registration::revision::PAYLOAD)
                            .and_then(|(_, v)| v.as_map())
                            .into_iter()
                            .flatten()
                            .filter_map(|(k, v)| Some((k.as_text()?, v)))
                            .collect()
                    } else {
                        object.iter().map(|(k, v)| (k.as_str(), v)).collect()
                    };
                    row["fields"] = json!(preview(fields, plan));
                    row["time"] = json!(timestamp);
                    Ok(())
                },
            )?;
        }
        Ok(if summary {
            json!({"objects":objects,"revisions":revisions,"bytes":bytes,"branch":branch})
        } else {
            json!({"rows":rows.into_values().collect::<Vec<_>>(),"next":next.map(|id|id.to_string())})
        })
    }
}

fn preview(fields: Vec<(&str, &ciborium::Value)>, plan: &RevisionFields) -> Vec<Value> {
    use ciborium::Value as D;
    preview_scalars(fields.into_iter().filter_map(|(name, v)| {
        if name == plan.object || name == plan.revision || name == plan.time { return None; }
        Some((name, match v {
            D::Integer(n) => (false, i128::from(*n).to_string()),
            D::Bool(n) => (false, n.to_string()),
            D::Float(n) => (false, n.to_string()),
            D::Text(s) if !s.is_empty() => (true, s.clone()),
            _ => return None,
        }))
    }))
}

fn preview_scalars<'a>(fields: impl Iterator<Item = (&'a str, (bool, String))>) -> Vec<Value> {
    let mut values: Vec<_> = fields.collect();
    values.sort_by_key(|(_, (text, _))| !*text);
    values.into_iter().take(3).map(|(name, (_, value))| {
        let mut chars = value.chars();
        let mut short: String = chars.by_ref().take(64).collect();
        if chars.next().is_some() { short.push('…'); }
        json!({"name":name,"value":short})
    }).collect()
}
