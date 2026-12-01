//! A relational projection of the registered taxonomy for PostgreSQL clients.
use super::*;
use rusqlite::{Connection, params};
use serde_json::Value as Json;
use std::collections::{BTreeMap, BTreeSet};

use data_seeds::registration::Snapshot;

#[derive(Default)]
pub(crate) struct CatalogCache {
    registry: Option<Snapshot>,
    databases: BTreeMap<String, Arc<Catalog>>,
}

pub struct Table {
    pub current: bool,
    pub path: Vec<String>,
    pub branches: Vec<u16>,
    pub fields: Vec<(String, Type)>,
    pub selectors: Vec<(String, Type)>,
    pub query_fields: Vec<String>,
    pub clocks: Vec<Arc<data_seeds::SeedDefinition>>,
}
pub struct Catalog {
    pub tables: BTreeMap<(String, String), Arc<Table>>,
    databases: BTreeSet<String>,
}

fn integer_type(bytes: u8, signed: bool) -> Type {
    match (bytes, signed) {
        (1, _) | (2, true) => Type::INT2,
        (2..=3, _) | (4, true) => Type::INT4,
        (4..=7, _) | (8, true) => Type::INT8,
        _ => Type::NUMERIC,
    }
}

pub(super) fn cast_type(spec: data_seeds::cast::Spec) -> Result<Type> {
    use data_seeds::cast::Target;
    let spec = spec.validate()?;
    Ok(match spec.target {
        Target::Int => integer_type(spec.bytes, true),
        Target::Uint => integer_type(spec.bytes, false),
        Target::Float if spec.bytes == 4 => Type::FLOAT4,
        Target::Float => Type::FLOAT8,
        Target::Bool => Type::BOOL,
    })
}

fn field_type(f: &Json) -> Type {
    let kind = f["type"].as_str().unwrap_or("");
    match kind {
        "BOOL" => Type::BOOL,
        "UUID" => Type::UUID,
        "F32" => Type::FLOAT4,
        "F64" => Type::FLOAT8,
        "I8" | "U8" | "I16" => Type::INT2,
        "U16" | "U24" | "I32" | "REF16" => Type::INT4,
        "I64" | "U32" => Type::INT8,
        "U64" => Type::NUMERIC,
        s if s.starts_with("UINT(") || s.starts_with("INT(") => {
            let n = s
                .split_once('(')
                .and_then(|(_, n)| n.trim_end_matches(')').parse::<u8>().ok())
                .unwrap_or(16);
            integer_type(n, s.starts_with("INT"))
        }
        s if s.starts_with("TIMESTAMP_") => Type::INT8,
        s if s.starts_with("BYTES") => Type::BYTEA,
        s if s.starts_with("STRING") => Type::TEXT,
        _ => Type::JSON,
    }
}
fn merge_type(fields: &mut Vec<(String, Type)>, name: &str, ty: &Type) {
    if let Some((_, old)) = fields.iter_mut().find(|(n, _)| n == name) {
        if *old != *ty {
            *old = if [Type::INT2, Type::INT4, Type::INT8, Type::NUMERIC].contains(old)
                && [Type::INT2, Type::INT4, Type::INT8, Type::NUMERIC].contains(ty)
            {
                Type::NUMERIC
            } else {
                Type::JSON
            };
        }
    } else {
        fields.push((name.to_owned(), ty.clone()));
    }
}
impl Catalog {
    pub fn read(node: &Node, database: &str) -> Result<Arc<Self>> {
        let mut cache = node.postgres_catalog.lock().unwrap();
        let trie = node.trie();
        if cache
            .registry
            .as_ref()
            .is_none_or(|old| !std::ptr::eq(old.registered(), trie.registered()))
        {
            cache.databases.clear();
            cache.registry = Some(trie.clone());
        }
        if let Some(catalog) = cache.databases.get(database) {
            return Ok(catalog.clone());
        }
        let catalog = Arc::new(Self::build(&trie, database)?);
        if catalog.database_exists(database) {
            cache.databases.insert(database.to_owned(), catalog.clone());
        }
        Ok(catalog)
    }

    fn build(trie: &Snapshot, database: &str) -> Result<Self> {
        let mut tables = BTreeMap::<(String, String), Table>::new();
        let mut databases = BTreeSet::new();
        for r in trie.definitions()?.resources() {
            let route = trie.route(r.branch)?;
            databases.insert(route.cache.clone());
            if route.cache != database {
                continue;
            }
            let current = route.pods()?.is_some();
            let table = crate::sql::relation_name(&route.resource, &route.resource_type, current);
            let path = vec![
                route.cache,
                route.service.clone(),
                route.resource,
                route.resource_type,
            ];
            let t = tables
                .entry((route.service, table.clone()))
                .or_insert_with(|| Table {
                    current,
                    path: path.clone(),
                    branches: vec![],
                    fields: vec![],
                    selectors: vec![],
                    query_fields: vec![],
                    clocks: vec![],
                });
            if t.path != path {
                return Err(format!(
                    "Ambiguous PostgreSQL relation {table} for {:?} and {:?}",
                    t.path, path
                )
                .into());
            }
            t.branches.push(r.branch);
        }
        for t in tables.values_mut() {
            for &branch in &t.branches {
                t.clocks.push(
                    trie.registered()
                        .definition(trie.route(branch)?.definition)?,
                );
            }
            for id in crate::sql::projection_definitions(trie, &t.branches)? {
                let definition = trie.registered().definition(id)?;
                for f in trie.registered().describe(id)?["fields"]
                    .as_array()
                    .ok_or("Missing fields")?
                {
                    let name = f["name"].as_str().ok_or("Missing field name")?;
                    let ty = if definition.is_event_id(name)
                        || f["selectors"]
                            .as_array()
                            .is_some_and(|s| s.iter().any(|a| a == "@object"))
                    {
                        Type::UUID
                    } else if definition.timestamp_unit(name) == Some("ms") {
                        Type::TIMESTAMPTZ
                    } else {
                        field_type(f)
                    };
                    merge_type(&mut t.fields, name, &ty);
                    for selector in f["selectors"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(Json::as_str)
                    {
                        merge_type(&mut t.selectors, selector, &ty);
                    }
                }
            }
            t.query_fields.extend(
                t.fields
                    .iter()
                    .chain(&t.selectors)
                    .map(|(name, _)| name.clone()),
            );
        }
        let tables = tables
            .into_iter()
            .map(|(key, table)| (key, Arc::new(table)))
            .collect();
        Ok(Self { tables, databases })
    }
    pub fn schema(&self) -> &str {
        self.tables.keys().next().map_or("public", |(s, _)| s)
    }
    pub fn database_exists(&self, name: &str) -> bool {
        name == "postgres" || self.databases.contains(name)
    }
    // SQLite evaluates only catalog expressions. Event rows always use the Seed reader.
    pub fn metadata(&self, database: &str, pid: i32) -> Result<Connection> {
        let c = Connection::open_in_memory()?;
        c.execute_batch(include_str!("catalog.sql"))?;
        for db in &self.databases {
            c.execute("insert into pg_database values(?,0)", [db])?;
        }
        let mut schemas = BTreeMap::new();
        for ((schema, name), t) in &self.tables {
            let next = schemas.len() as i64 + 1;
            let ns = *schemas.entry(schema.clone()).or_insert(next);
            c.execute(
                "insert or ignore into pg_namespace values(?,?)",
                params![ns, schema],
            )?;
            let oid = 65536 + i64::from(*t.branches.iter().min().ok_or("Missing branch")?);
            c.execute(
                "insert into pg_class values(?,?,?,'r',-1)",
                params![oid, name, ns],
            )?;
            for (i, (field, ty)) in t.fields.iter().enumerate() {
                c.execute(
                    "insert into pg_attribute values(?,?,?,?,0,0,-1)",
                    params![oid, i as i64 + 1, field, ty.oid()],
                )?;
                c.execute("insert or ignore into pg_type(oid,typname,typnamespace,typrelid,typelem,typarray) values(?,?,0,0,0,0)",params![ty.oid(),ty.name()])?;
            }
        }
        let flags = rusqlite::functions::FunctionFlags::SQLITE_UTF8;
        for (name, value) in [
            ("version", "PostgreSQL 16.0 (Trie Trunk)"),
            ("current_schema", self.schema()),
            ("current_database", database),
        ] {
            let value = value.to_string();
            c.create_scalar_function(name, 0, flags, move |_| Ok(value.clone()))?;
        }
        c.create_scalar_function("pg_backend_pid", 0, flags, move |_| Ok(pid))?;
        c.create_scalar_function("col_description", 2, flags, |_| Ok(None::<String>))?;
        c.create_scalar_function("quote_ident", 1, flags, |ctx| {
            let s = ctx.get::<String>(0)?;
            Ok(quote(&s))
        })?;
        c.create_scalar_function("format_type", 2, flags, |ctx| {
            Ok(Type::from_oid(ctx.get::<u32>(0)?).map(|ty| ty.name().to_owned()))
        })?;
        c.create_scalar_function("format", 3, flags, |ctx| {
            let template = ctx.get::<String>(0)?;
            if template != "%I.%I" {
                return Err(rusqlite::Error::InvalidQuery);
            }
            Ok(format!(
                "{}.{}",
                quote(&ctx.get::<String>(1)?),
                quote(&ctx.get::<String>(2)?)
            ))
        })?;
        c.execute_batch("pragma query_only=on")?;
        c.set_limit(rusqlite::limits::Limit::SQLITE_LIMIT_LENGTH, 1 << 20)?;
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        c.progress_handler(1000, Some(move || std::time::Instant::now() >= deadline))?;
        Ok(c)
    }
}
pub fn quote(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}
