//! Prepared statements retain syntax and registered relation bindings across portal executions.
use super::*;
use std::sync::Weak;

pub(in crate::postgres) enum Input {
    Text(String),
    Prepared(Arc<Prepared>),
}

enum Parsed {
    Metadata(Box<Query>),
    Events(Box<Query>),
}

impl Parsed {
    fn parse(sql: &str) -> Result<Self> {
        if sql.len() > 64 * 1024 {
            return Err("SQL exceeds adapter limit".into());
        }
        let mut statements = data_seeds::language::statements(&PostgreSqlDialect {}, sql)?;
        if statements.len() != 1 {
            return Err("Send one SELECT statement".into());
        }
        let Statement::Query(query) = statements.pop().unwrap() else {
            return Err("This PostgreSQL interface is read-only".into());
        };
        let system = match query.body.as_ref() {
            SetExpr::Select(select) => match select.from.first().map(|from| &from.relation) {
                None => true,
                Some(TableFactor::Derived { subquery, .. }) => {
                    matches!(subquery.body.as_ref(), SetExpr::Values(_))
                }
                Some(TableFactor::Table { name, .. }) => match parts(name).as_slice() {
                    [schema, _] => matches!(schema.as_str(), "pg_catalog" | "information_schema"),
                    [table] => table.starts_with("pg_"),
                    _ => false,
                },
                _ => false,
            },
            _ => false,
        };
        Ok(if system {
            Self::Metadata(query)
        } else {
            Self::Events(query)
        })
    }
}

#[derive(Clone)]
pub(super) struct Bound {
    pub query: Box<Query>,
    pub left: Arc<Table>,
    pub right: Option<Arc<Table>>,
}
impl Bound {
    fn new(mut query: Box<Query>, cat: &Catalog) -> Result<Self> {
        data_seeds::language::normalize_query(&mut query)?;
        let SetExpr::Select(select) = query.body.as_mut() else {
            return Err("Expected SELECT".into());
        };
        let [from] = select.from.as_mut_slice() else {
            return Err("Expected one event source or a binary join".into());
        };
        let join = !from.joins.is_empty();
        let left = relation(&mut from.relation, cat, join)?;
        let right = if let Some(j) = from.joins.first_mut() {
            Some(relation(&mut j.relation, cat, true)?)
        } else {
            None
        };
        Ok(Self { query, left, right })
    }
}

pub(in crate::postgres) struct Prepared {
    parsed: Parsed,
    binding: Mutex<Option<(Weak<Catalog>, Bound)>>,
}

pub(super) enum Execution {
    Metadata(Box<Query>),
    Events(Bound),
}

impl Input {
    pub(super) fn resolve(self, catalog: &Arc<Catalog>) -> Result<Execution> {
        match self {
            Self::Text(sql) => match Parsed::parse(&sql)? {
                Parsed::Metadata(q) => Ok(Execution::Metadata(q)),
                Parsed::Events(q) => Ok(Execution::Events(Bound::new(q, catalog)?)),
            },
            Self::Prepared(statement) => match &statement.parsed {
                Parsed::Metadata(q) => Ok(Execution::Metadata(q.clone())),
                Parsed::Events(q) => {
                    let mut binding = statement.binding.lock().unwrap();
                    let identity = Arc::downgrade(catalog);
                    if let Some((previous, bound)) = binding.as_ref()
                        && previous.ptr_eq(&identity)
                    {
                        return Ok(Execution::Events(bound.clone()));
                    }
                    let bound = Bound::new(q.clone(), catalog)?;
                    *binding = Some((identity, bound.clone()));
                    Ok(Execution::Events(bound))
                }
            },
        }
    }
}

pub(in crate::postgres) struct Parser;
#[async_trait]
impl pgwire::api::stmt::QueryParser for Parser {
    type Statement = Arc<Prepared>;

    async fn parse_sql<C: ClientInfo + Unpin + Send + Sync>(
        &self,
        _: &C,
        sql: &str,
        _: &[Option<Type>],
    ) -> PgWireResult<Option<Self::Statement>> {
        let sql = sql.to_owned();
        let parsed = tokio::task::spawn_blocking(move || Parsed::parse(&sql))
            .await
            .map_err(fail)?
            .map_err(fail)?;
        Ok(Some(Arc::new(Prepared {
            parsed,
            binding: Mutex::default(),
        })))
    }

    // Backend's Describe handlers resolve these with the current catalog and portal format.
    fn get_parameter_types(&self, _: &Self::Statement) -> PgWireResult<Vec<Type>> {
        Ok(Vec::new())
    }
    fn get_result_schema(
        &self,
        _: &Self::Statement,
        _: Option<&Format>,
    ) -> PgWireResult<Vec<FieldInfo>> {
        Ok(Vec::new())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use data_seeds::{Field, doc};

    #[test]
    fn prepared_binding_tracks_promoted_definitions() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let node = Node::install(&tmp.path().join("node"), "Prepared SQL")?;
        let prepared = Arc::new(Prepared {
            parsed: Parsed::parse(r#"SELECT * FROM public."meters.reading""#)?,
            binding: Mutex::default(),
        });
        let describe = || {
            super::super::prepare(
                &node,
                "lab",
                "UTC",
                1,
                Input::Prepared(prepared.clone()),
                &[],
                true,
                &Arc::default(),
            )
        };
        assert!(describe().is_err());
        let mut previous = None;
        for (minor, width, expected) in [(1, 2, Type::INT2), (2, 4, Type::INT4)] {
            let definition = doc::new("reading")
                .version(1, minor)
                .field(
                    Field::new("time")
                        .r#type("uint")
                        .size(6)
                        .annotation("@time"),
                )
                .field(
                    Field::new("id")
                        .r#type("bytes")
                        .size(10)
                        .annotation("@event"),
                )
                .field(Field::new("reading").r#type("int").size(width))
                .sign()?;
            node.register_fresh(
                &crate::Destination {
                    cache: "lab".into(),
                    service: "public".into(),
                    resource: "meters".into(),
                    resource_type: "reading".into(),
                    file: format!("reading-{minor}.rx"),
                },
                definition.bytes()?,
            )?;
            let current = Catalog::read(&node, "lab")?;
            assert!(Arc::ptr_eq(&current, &Catalog::read(&node, "lab")?));
            if let Some(old) = previous.replace(current) {
                assert!(!Arc::ptr_eq(&old, previous.as_ref().unwrap()));
            }
            assert!(describe()?.columns.contains(&("reading".into(), expected)));
        }
        Ok(())
    }
}
