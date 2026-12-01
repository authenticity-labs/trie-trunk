//! Definition-local state field addresses. Top-level ordinals retain their wire
//! meaning. One level of declared record members follows in Definition order.
use crate::{Document, Error, SeedDefinition, error};
use ciborium::Value as Data;
use pil_codec::{api::NativeValue, authoring_language::language as lang};
use std::{borrow::Cow, collections::HashMap, ops::Range};

pub(crate) type Members = [(Data, Data)];

pub(crate) fn member<'a>(object: &'a Members, key: &str) -> Option<&'a Data> {
    object
        .iter()
        .find(|(k, _)| k.as_text() == Some(key))
        .map(|(_, v)| v)
}

fn segment(name: &str) -> String {
    name.replace('\\', "\\\\").replace('.', "\\.")
}

pub(crate) fn scalar(f: &lang::Field) -> Option<(&'static str, bool)> {
    let [outer, inner] = f.base_kind();
    let kind = match (outer, inner) {
        (lang::ENUM, k) | (k, 0) => k,
        _ => return None,
    };
    Some((
        match kind {
            lang::TSTR => "tstr",
            lang::UINT => "uint",
            lang::INT => "int",
            lang::BOOL => "bool",
            _ => return None,
        },
        outer == lang::ENUM,
    ))
}

fn reserved(tags: &[String]) -> bool {
    tags.iter().any(|a| {
        matches!(
            a.split('(').next(),
            Some(
                "@event"
                    | "@object"
                    | "@log"
                    | "@record"
                    | "@revision"
                    | "@id"
                    | "@time"
                    | "@timestamp"
                    | "@leaf"
            )
        )
    })
}

pub(crate) struct StateField {
    pub path: String,
    pub name: String,
    pub parent: Option<usize>,
    pub kind: Option<(&'static str, bool)>,
}

#[derive(Default)]
pub(crate) struct Paths {
    pub fields: Vec<StateField>,
    children: Vec<Range<usize>>,
    by_path: HashMap<String, usize>,
}

impl Paths {
    pub fn new(doc: &Document, root: usize) -> Result<Self, Error> {
        let mut paths = Self::default();
        let fs = &doc.definitions()[root].fields;
        if !fs
            .iter()
            .any(|f| f.annotations.iter().any(|a| a == "@object"))
        {
            return Ok(paths);
        }
        for f in fs {
            paths.fields.push(StateField {
                path: segment(&f.name),
                name: f.name.clone(),
                parent: None,
                kind: scalar(f).filter(|_| !reserved(&f.annotations)),
            });
        }
        for (i, f) in fs.iter().enumerate() {
            let start = paths.fields.len();
            let children: Cow<'_, [lang::Field]> = match f.base_kind() {
                [lang::OBJECT, target] => Cow::Borrowed(
                    &doc.definitions()
                        .get(target as usize)
                        .ok_or_else(|| error("unknown object type"))?
                        .fields,
                ),
                [lang::RECORD, _] => Cow::Owned(
                    f.values
                        .iter()
                        .cloned()
                        .map(serde_json::from_value)
                        .collect::<Result<_, _>>()
                        .map_err(|e| error(e.to_string()))?,
                ),
                _ => Cow::Borrowed(&[]),
            };
            for child in children.iter() {
                paths.fields.push(StateField {
                    path: format!("{}.{}", paths.fields[i].path, segment(&child.name)),
                    name: child.name.clone(),
                    parent: Some(i),
                    kind: scalar(child)
                        .filter(|_| !reserved(&f.annotations) && !reserved(&child.annotations)),
                });
            }
            paths.children.push(start..paths.fields.len());
        }
        paths.by_path = paths
            .fields
            .iter()
            .enumerate()
            .map(|(i, f)| (f.path.clone(), i))
            .collect();
        Ok(paths)
    }
    pub fn children(&self, field: usize) -> Range<usize> {
        self.children[field].clone()
    }
    pub fn ordinal(&self, path: &str) -> Option<usize> {
        self.by_path.get(path).copied()
    }
    pub fn get<'a>(&self, i: usize, object: &'a Members) -> Option<&'a Data> {
        let f = &self.fields[i];
        let members = match f.parent {
            None => object,
            Some(p) => member(object, &self.fields[p].name)?.as_map()?.as_slice(),
        };
        member(members, &f.name)
    }
}

impl SeedDefinition {
    pub(crate) fn state_value<'a>(
        &'a self,
        i: usize,
        bytes: &'a [u8],
    ) -> Result<NativeValue<'a>, Error> {
        if i < self.rx.definition().fields().len() {
            return self.rx.read_field(i, bytes);
        }
        let f = self
            .state_fields
            .fields
            .get(i)
            .ok_or_else(|| error("unknown state field"))?;
        let Some(p) = f.parent else {
            return self.rx.read_field(i, bytes);
        };
        let NativeValue::Composite(Data::Map(mut m)) = self.rx.read_field(p, bytes)? else {
            return Err(error("invalid child state value"));
        };
        if m.len() != 1 || m[0].0.as_text() != Some(&f.name) {
            return Err(error("child state address mismatch"));
        }
        Ok(NativeValue::Composite(m.pop().unwrap().1))
    }
}
