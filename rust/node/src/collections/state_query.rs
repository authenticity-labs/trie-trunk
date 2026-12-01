//! Plan field predicates over immutable trie values, then select current UUID
//! postings. Only text subexpressions need a Tantivy query.
use super::state_index::StateIndex;
use crate::{Result, registration::invalid};
use rusqlite::{params_from_iter, types::Value as Param};
use serde_json::{Value, json};
use tantivy::{
    query_grammar::{Occur, UserInputAst as Ast, UserInputBound as Bound, UserInputLeaf as Leaf},
    tokenizer::{TextAnalyzer, TokenStream},
};

pub(super) struct Selection {
    sql: String,
    args: Vec<Param>,
}
impl Selection {
    fn empty() -> Self {
        Self {
            sql: "SELECT oid FROM objects WHERE 0".into(),
            args: vec![],
        }
    }
    fn combine(self, op: &str, other: Self) -> Self {
        let mut args = self.args;
        args.extend(other.args);
        Self {
            sql: format!(
                "SELECT oid FROM ({}) {op} SELECT oid FROM ({})",
                self.sql, other.sql
            ),
            args,
        }
    }
    pub fn page(&self, state: &StateIndex) -> Result<Value> {
        let mut q = state.db.prepare(&format!(
            "SELECT objects.id, objects.preview FROM (SELECT oid FROM ({}) ORDER BY oid LIMIT 101) AS page JOIN objects USING(oid) ORDER BY page.oid",
            self.sql
        ))?;
        let mut cursor = q.query(params_from_iter(&self.args))?;
        let mut ids = Vec::new();
        let mut rows = Vec::new();
        while let Some(row) = cursor.next()? {
            if ids.len() == 100 {
                return Ok(json!({"ids":ids,"rows":rows,"hasMore":true}));
            }
            let id = row.get_ref(0)?.as_str()?;
            let fields: Value = serde_json::from_str(row.get_ref(1)?.as_str()?)?;
            rows.push(json!({"id":id,"fields":fields}));
            ids.push(id.to_owned());
        }
        Ok(json!({"ids":ids,"rows":rows,"hasMore":false}))
    }
    pub fn contains(&self, state: &StateIndex, id: &str) -> Result<bool> {
        let mut q = state.db.prepare_cached(&format!(
            "SELECT EXISTS(SELECT 1 FROM ({}) WHERE oid=(SELECT oid FROM objects WHERE id=?))",
            self.sql
        ))?;
        let id = Param::Text(id.into());
        Ok(
            q.query_row(params_from_iter(self.args.iter().chain([&id])), |r| {
                r.get(0)
            })?,
        )
    }

    fn into_ast(self, state: &StateIndex) -> Result<Ast> {
        let mut q = state.db.prepare(&format!(
            "SELECT objects.id FROM ({}) JOIN objects USING(oid)",
            self.sql
        ))?;
        let ids = q
            .query_map(params_from_iter(&self.args), |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(Ast::Leaf(Box::new(Leaf::Set {
            field: Some("id".into()),
            elements: ids,
        })))
    }
}
pub(super) enum Plan {
    State(Selection),
    Text(Ast),
    Conjunction(Selection, Ast),
}
impl Plan {
    pub fn into_ast(self, state: &StateIndex) -> Result<Ast> {
        match self {
            Self::State(s) => s.into_ast(state),
            Self::Text(a) => Ok(a),
            Self::Conjunction(selection, ast) => Ok(Ast::Clause(vec![
                (Some(Occur::Must), ast),
                (Some(Occur::Must), selection.into_ast(state)?),
            ])),
        }
    }
}
fn tokens(analyzer: &mut TextAnalyzer, s: &str) -> Vec<(usize, String)> {
    let mut words = vec![];
    analyzer
        .token_stream(s)
        .process(&mut |t| words.push((t.position, t.text.clone())));
    words
}

fn compare(v: &Value, word: &str) -> Option<std::cmp::Ordering> {
    if let Some(s) = v.as_str() {
        return Some(pil_codec::text::compare(s,word));
    }
    if let Some(n) = v.as_i64() {
        return Some(i128::from(n).cmp(&word.parse().ok()?));
    }
    if let Some(n) = v.as_u64() {
        return Some(i128::from(n).cmp(&word.parse().ok()?));
    }
    if let Some(s) = v.get("$integer").and_then(Value::as_str) {
        return Some(s.parse::<i128>().ok()?.cmp(&word.parse().ok()?));
    }
    if let Some(n) = v.as_f64() {
        return n.partial_cmp(&word.parse().ok()?);
    }
    if let Some(b) = v.as_bool() {
        return Some(b.cmp(&word.parse().ok()?));
    }
    None
}

fn bound(v: &Value, b: &Bound, lower: bool) -> bool {
    let (s, inclusive) = match b {
        Bound::Unbounded => return true,
        Bound::Inclusive(s) => (s, true),
        Bound::Exclusive(s) => (s, false),
    };
    compare(v, s)
        .is_some_and(|o| if lower { o.is_gt() } else { o.is_lt() } || inclusive && o.is_eq())
}

fn selection(state: &StateIndex, field: &str, leaf: &Leaf) -> Result<Selection> {
    let mut analyzer = super::analyzer::analyzer();
    let words = match leaf {
        Leaf::Literal(l) => tokens(&mut analyzer, &l.phrase),
        _ => vec![],
    };
    let matches = |v: &Value, analyzer: &mut TextAnalyzer| -> bool {
        match leaf {
            Leaf::Exists { .. } => !v.is_null(),
            Leaf::Range { lower, upper, .. } => bound(v, lower, true) && bound(v, upper, false),
            Leaf::Set { elements, .. } => elements
                .iter()
                .any(|s| compare(v, s).is_some_and(|o| o.is_eq())),
            Leaf::Literal(l) => {
                let Some(s) = v.as_str() else {
                    return compare(v, &l.phrase).is_some_and(|o| o.is_eq());
                };
                let actual = tokens(analyzer, s);
                !words.is_empty()
                    && actual.windows(words.len()).any(|chunk| {
                        // Field-qualified strings previously used Tantivy's JSON
                        // phrase semantics: exact relative token positions.
                        chunk
                            .iter()
                            .zip(&words)
                            .all(|((pa, a), (pb, b))| pa - chunk[0].0 == pb - words[0].0 && a == b)
                    })
            }
            _ => false,
        }
    };
    if matches!(leaf, Leaf::Exists { .. }) {
        return Ok(Selection{sql:"SELECT oid FROM postings WHERE field=? AND (leaf IS NOT NULL OR residual IS NOT NULL)".into(),args:vec![Param::Text(field.to_owned())]});
    }
    let model = &state.model.0[field];
    let known = model
        .edges
        .iter()
        .filter_map(|(id, v)| matches(v, &mut analyzer).then_some(*id))
        .collect::<Vec<_>>();
    let mut residual = vec![];
    let mut q = state.db.prepare_cached(
        "SELECT DISTINCT residual FROM postings WHERE field=? AND residual IS NOT NULL",
    )?;
    for raw in q.query_map([field], |r| r.get::<_, String>(0))? {
        let raw = raw?;
        if matches(&serde_json::from_str(&raw)?, &mut analyzer) {
            residual.push(raw);
        }
    }
    let arm = |col: &str, values: String| Selection {
        sql: format!(
            "SELECT oid FROM postings WHERE field=? AND {col} IN (SELECT value FROM json_each(?))"
        ),
        args: vec![Param::Text(field.to_owned()), Param::Text(values)],
    };
    let mut s = None;
    if !known.is_empty() {
        s = Some(arm("leaf", serde_json::to_string(&known)?));
    }
    if !residual.is_empty() {
        let r = arm("residual", serde_json::to_string(&residual)?);
        s = Some(match s {
            Some(k) => k.combine("UNION", r),
            None => r,
        });
    }
    Ok(s.unwrap_or_else(Selection::empty))
}
pub(super) fn plan(state: &StateIndex, ast: Ast) -> Result<Plan> {
    match ast {
        Ast::Boost(a, boost) => match plan(state, *a)? {
            Plan::Text(a) => Ok(Plan::Text(Ast::Boost(Box::new(a), boost))),
            s => Ok(s),
        },
        Ast::Clause(items) => {
            let items = items
                .into_iter()
                .map(|(o, a)| Ok((o, plan(state, a)?)))
                .collect::<Result<Vec<_>>>()?;
            if items.iter().any(|(_, p)| !matches!(p, Plan::State(_))) {
                if items.iter().all(|(o, _)| *o == Some(Occur::Must))
                    && items.iter().any(|(_, p)| matches!(p, Plan::State(_)))
                {
                    let mut native = None;
                    let mut text = Vec::new();
                    for (o, p) in items {
                        match p {
                            Plan::State(part) => {
                                native = Some(match native {
                                    Some(s) => Selection::combine(s, "INTERSECT", part),
                                    None => part,
                                })
                            }
                            p => text.push((o, p.into_ast(state)?)),
                        }
                    }
                    let selection = native.expect("clause has a state predicate");
                    if selection.args.is_empty() {
                        return Ok(Plan::State(selection));
                    }
                    return Ok(Plan::Conjunction(selection, Ast::Clause(text)));
                }
                return Ok(Plan::Text(Ast::Clause(
                    items
                        .into_iter()
                        .map(|(o, p)| Ok((o, p.into_ast(state)?)))
                        .collect::<Result<_>>()?,
                )));
            }
            let required = items.iter().any(|(o, _)| *o == Some(Occur::Must));
            let mut yes = None;
            let mut no = None;
            for (o, p) in items {
                let Plan::State(s) = p else { unreachable!() };
                let (set, op) = match o.unwrap_or(Occur::Should) {
                    Occur::Must => (&mut yes, "INTERSECT"),
                    Occur::Should if required => continue,
                    Occur::Should => (&mut yes, "UNION"),
                    Occur::MustNot => (&mut no, "UNION"),
                };
                *set = Some(match set.take() {
                    Some(v) => Selection::combine(v, op, s),
                    None => s,
                });
            }
            let yes = yes.ok_or_else(|| invalid("A query needs a positive clause"))?;
            Ok(Plan::State(if let Some(no) = no {
                yes.combine("EXCEPT", no)
            } else {
                yes
            }))
        }
        Ast::Leaf(leaf) => {
            let field = match &*leaf {
                Leaf::Literal(l) => l.field_name.as_deref(),
                Leaf::Range { field, .. } | Leaf::Set { field, .. } => field.as_deref(),
                Leaf::Exists { field } => Some(field.as_str()),
                Leaf::All => return Ok(Plan::Text(Ast::Leaf(leaf))),
            };
            if let Some(f) = field {
                let name = f.strip_prefix("fields.").unwrap_or(f);
                if state.model.0.contains_key(name)
                    && (f.starts_with("fields.")
                        || !matches!(f, "id" | "_text" | "fields" | "state"))
                {
                    return Ok(Plan::State(selection(state, name, &leaf)?));
                }
            } else if matches!(&*leaf, Leaf::Literal(_)) {
                let mut terms = vec![];
                for f in state.model.0.keys() {
                    let s = selection(state, f, &leaf)?;
                    if !s.args.is_empty() {
                        terms.push(s);
                    }
                }
                if let Some(s) = terms.into_iter().reduce(|a, b| a.combine("UNION", b)) {
                    return Ok(Plan::Text(Ast::Clause(vec![
                        (Some(Occur::Should), Ast::Leaf(leaf)),
                        (Some(Occur::Should), s.into_ast(state)?),
                    ])));
                }
            }
            Ok(Plan::Text(Ast::Leaf(leaf)))
        }
    }
}
