use crate::{Filter, QueryPlan, Result};
use std::ops::Bound;
use tantivy::Term;
use tantivy::query::{
    AllQuery, BooleanQuery, EmptyQuery, FuzzyTermQuery, Occur, PhrasePrefixQuery, PhraseQuery,
    Query, RangeQuery, RegexQuery, TermQuery,
};
use tantivy::schema::{Field, IndexRecordOption, Schema};
use tantivy::tokenizer::TokenStream;
use tantivy::{Index, IndexReader};

pub fn search(
    index: &Index,
    reader: &IndexReader,
    r: &QueryPlan<'_>,
    cancel: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
) -> Result<Vec<u64>> {
    let collector = crate::collector::CandidateCollector::new(r.ranges, cancel);
    collector.check()?;
    if collector.is_empty() {
        return Ok(Vec::new());
    }
    let searcher = reader.searcher();
    let schema = index.schema();
    // The caller derives these address boundaries from its time trie and UUIDv7
    // index. Do not enumerate address terms to build a second time-window index.
    let mut clauses: Vec<(Occur, Box<dyn Query>)> = Vec::new();
    for filter in r.filters {
        clauses.push((Occur::Must, predicate(&schema, filter)?));
    }
    if !r.text.is_empty() {
        clauses.push((Occur::Must, text_query(index, &searcher, r)?));
    }
    let query: Box<dyn Query> = if clauses.is_empty() {
        Box::new(AllQuery)
    } else {
        Box::new(BooleanQuery::new(clauses))
    };
    collect_addresses(&searcher, query.as_ref(), &collector)
}

pub fn addresses(searcher: &tantivy::Searcher, query: &dyn Query, ranges: &[(u64,u64)]) -> Result<Vec<u64>> {
    collect_addresses(searcher, query, &crate::collector::CandidateCollector::new(ranges, None))
}
fn collect_addresses(searcher: &tantivy::Searcher, query: &dyn Query, collector: &crate::collector::CandidateCollector) -> Result<Vec<u64>> {
    let mut rows = searcher.search(query, collector)?;
    rows.sort_unstable();
    rows.dedup();
    Ok(rows)
}
pub fn text_query(
    index: &Index,
    searcher: &tantivy::Searcher,
    r: &QueryPlan<'_>,
) -> Result<Box<dyn Query>> {
    if r.mode == "contains" {
        let queries = index
            .schema()
            .fields()
            .filter(|(_, e)| e.name().starts_with('c'))
            .map(|(f, _)| substring(f, &r.text))
            .collect::<Result<Vec<_>>>()?;
        return Ok(union(queries));
    }
    let mut analyzer = index
        .tokenizers()
        .get("default")
        .ok_or("missing tokenizer")?;
    let mut stream = analyzer.token_stream(&r.text);
    let mut words = Vec::new();
    while stream.advance() {
        words.push(stream.token().text.clone());
    }
    if words.is_empty() {
        return Ok(Box::new(EmptyQuery));
    }
    if words.len() > 64 {
        return Err("search supports at most 64 terms".into());
    }
    let fields: Vec<Field> = index
        .schema()
        .fields()
        .filter(|(_, e)| e.name().starts_with('t'))
        .map(|(f, _)| f)
        .collect();
    let term_query = |f: Field, w: &str| -> Box<dyn Query> {
        let term = Term::from_field_text(f, w);
        if r.mode == "fuzzy" {
            Box::new(FuzzyTermQuery::new(term, 1, true))
        } else {
            Box::new(TermQuery::new(term, IndexRecordOption::Basic))
        }
    };
    match r.mode {
        "terms" | "fuzzy" => Ok(Box::new(BooleanQuery::new(
            words
                .iter()
                .map(|w| {
                    (
                        Occur::Must,
                        union(fields.iter().map(|&f| term_query(f, w)).collect()),
                    )
                })
                .collect(),
        ))),
        "phrase" | "prefix" => Ok(union(
            fields
                .iter()
                .map(|&f| {
                    let terms: Vec<_> = words.iter().map(|w| Term::from_field_text(f, w)).collect();
                    Ok(if r.mode == "prefix" {
                        let mut query = PhrasePrefixQuery::new(terms);
                        // Tantivy preallocates this many posting readers. Count only
                        // matching dictionary terms, without truncating valid matches.
                        let prefix = words.last().unwrap().as_bytes();
                        let mut expansions = 0u32;
                        for segment in searcher.segment_readers() {
                            let inverted = segment.inverted_index(f)?;
                            let mut stream = inverted.terms().range().ge(prefix).into_stream()?;
                            let mut count = 0u32;
                            while stream.advance() && stream.key().starts_with(prefix) {
                                count = count.checked_add(1).ok_or("Too many prefix expansions")?;
                            }
                            expansions = expansions.max(count);
                        }
                        query.set_max_expansions(expansions.max(1));
                        Box::new(query) as Box<dyn Query>
                    } else if terms.len() == 1 {
                        term_query(f, &words[0])
                    } else {
                        Box::new(PhraseQuery::new(terms))
                    })
                })
                .collect::<Result<Vec<_>>>()?,
        )),
        _ => Err("unsupported indexed text mode".into()),
    }
}
fn union(queries: Vec<Box<dyn Query>>) -> Box<dyn Query> {
    if queries.is_empty() {
        Box::new(EmptyQuery)
    } else {
        Box::new(BooleanQuery::new(
            queries.into_iter().map(|q| (Occur::Should, q)).collect(),
        ))
    }
}
pub fn substring(field: Field, text: &str) -> Result<Box<dyn Query>> {
    let mut escaped = String::new();
    for c in text.chars() {
        if "\\.*+?()[]{}|^$".contains(c) {
            escaped.push('\\');
        }
        escaped.push(c);
    }
    Ok(Box::new(RegexQuery::from_pattern(
        &format!(".*{}.*", escaped),
        field,
    )?))
}
pub fn predicate(s: &Schema, f: &Filter) -> Result<Box<dyn Query>> {
    if f.kind == "finite" {
        let field = s.get_field(&format!("f{}", f.k))?;
        return Ok(Box::new(RangeQuery::new(
            Bound::Included(Term::from_field_f64(field, -f64::MAX)),
            Bound::Included(Term::from_field_f64(field, f64::MAX)),
        )));
    }
    if f.kind == "never" {
        return Ok(Box::new(EmptyQuery));
    }
    if f.op == "!=" {
        let equal = Filter {
            k: f.k,
            kind: f.kind.clone(),
            op: "==".into(),
            value: f.value.clone(),
            code: f.code,
        };
        let present: Box<dyn Query> = if f.kind == "f" {
            predicate(
                s,
                &Filter {
                    k: f.k,
                    kind: "finite".into(),
                    ..Default::default()
                },
            )?
        } else {
            Box::new(TermQuery::new(
                Term::from_field_u64(s.get_field(&format!("p{}", f.k))?, 2),
                IndexRecordOption::Basic,
            ))
        };
        return Ok(Box::new(BooleanQuery::new(vec![
            (Occur::Must, present),
            (Occur::MustNot, predicate(s, &equal)?),
        ])));
    }
    if f.kind == "c" {
        return substring(s.get_field(&format!("c{}", f.k))?, &f.value);
    }
    if f.kind == "m" {
        let exact = s.get_field(&format!("e{}", f.k))?;
        let mut terms: Vec<Box<dyn Query>> = vec![Box::new(TermQuery::new(
            Term::from_field_text(exact, &f.value),
            IndexRecordOption::Basic,
        ))];
        if let Some(code) = f.code {
            terms.push(Box::new(TermQuery::new(
                Term::from_field_u64(s.get_field(&format!("u{}", f.k))?, code),
                IndexRecordOption::Basic,
            )));
        }
        return Ok(union(terms));
    }
    let field = s.get_field(&format!("{}{}", f.kind, f.k))?;
    let term = match f.kind.as_str() {
        "u" | "p" => Term::from_field_u64(field, f.value.parse()?),
        "i" => Term::from_field_i64(field, f.value.parse()?),
        "f" => Term::from_field_f64(field, f.value.parse()?),
        "b" => Term::from_field_bool(field, f.value.parse()?),
        "e" => Term::from_field_text(field, &f.value),
        _ => return Err("unsupported predicate kind".into()),
    };
    Ok(match f.op.as_str() {
        "==" => Box::new(TermQuery::new(term, IndexRecordOption::Basic)),
        ">" => Box::new(RangeQuery::new(Bound::Excluded(term), Bound::Unbounded)),
        ">=" => Box::new(RangeQuery::new(Bound::Included(term), Bound::Unbounded)),
        "<" => Box::new(RangeQuery::new(Bound::Unbounded, Bound::Excluded(term))),
        "<=" => Box::new(RangeQuery::new(Bound::Unbounded, Bound::Included(term))),
        _ => return Err("unsupported indexed predicate".into()),
    })
}
