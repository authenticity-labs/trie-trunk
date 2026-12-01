//! A mask is a necessary condition for a positive predicate. A matching shape
//! always leaves the exact comparison to the ordinary predicate evaluator.
use crate::{
    Compare, MemoryBudget, MemoryLease,
    query::{Expression, TextOp},
    storage::shape::{NON_TEXT, Shapes, attribute},
};
use std::{collections::HashMap, sync::Arc};

pub(crate) struct RejectMask {
    words: Vec<u64>,
    _lease: MemoryLease,
}
impl RejectMask {
    pub(super) fn rejects(&self, id: u16) -> bool {
        self.words
            .get(usize::from(id) / 64)
            .is_some_and(|w| w & (1u64 << (id % 64)) != 0)
    }
}
pub(crate) type ShapeMasks = HashMap<(usize, usize), Option<Arc<RejectMask>>>;

enum Rule {
    #[cfg(feature = "planner-lab")]
    AtLeast(usize, u8),
    Equal(usize, u8),
    Initial(usize, u8),
    Null(usize),
    Absent(usize),
    Present(usize),
    And(Vec<Rule>),
    Or(Vec<Rule>),
}
impl Rule {
    fn bind(expr: &Expression, shapes: &Shapes) -> Option<Self> {
        let pos = |f: &Option<usize>| f.filter(|&i| i < shapes.width);
        Some(match expr {
            #[cfg(feature = "planner-lab")]
            Expression::Compare(f, Compare::Ge, v) if crate::planner_lab::NUMERIC_SHAPE_PRUNING.get() => {
                let ordinal = pos(f)?;
                let bands = shapes.bands.as_ref().filter(|b| usize::from(b.field) == ordinal)?;
                Self::AtLeast(ordinal, bands.first_candidate(v)?)
            }
            Expression::Compare(f, Compare::Eq, v) => Self::Equal(pos(f)?, attribute(v.text()?)),
            Expression::Text(f, s, TextOp::VerbatimEqual) => Self::Equal(pos(f)?, attribute(s)),
            Expression::Text(f, s, TextOp::Prefix | TextOp::VerbatimPrefix) => {
                let code = attribute(s);
                if code < 3 || (code - 3) % 38 == 37 {
                    return None;
                }
                Self::Initial(pos(f)?, (code - 3) % 38)
            }
            Expression::Null(f) => Self::Null(pos(f)?),
            Expression::Present(f) => Self::Present(pos(f)?),
            Expression::Absent(f) => Self::Absent(pos(f)?),
            Expression::And(parts) => {
                let rules: Vec<_> = parts.iter().filter_map(|p| Self::bind(p, shapes)).collect();
                if rules.is_empty() {
                    return None;
                }
                Self::And(rules)
            }
            Expression::Or(parts) => Self::Or(
                parts
                    .iter()
                    .map(|p| Self::bind(p, shapes))
                    .collect::<Option<_>>()?,
            ),
            _ => return None,
        })
    }
    fn rejects(&self, s: &[u8]) -> bool {
        match self {
            #[cfg(feature = "planner-lab")]
            Self::AtLeast(i, first) => (crate::planner_lab::numeric_bands::FIRST..*first).contains(&s[*i]),
            Self::Equal(i, v) => s[*i] < NON_TEXT && s[*i] != *v,
            Self::Initial(i, v) => s[*i] < NON_TEXT && (s[*i] < 3 || (s[*i] - 3) % 38 != *v),
            Self::Null(i) => s[*i] != 1,
            Self::Absent(i) => s[*i] != 0,
            Self::Present(i) => s[*i] == 0,
            Self::And(r) => r.iter().any(|p| p.rejects(s)),
            Self::Or(r) => r.iter().all(|p| p.rejects(s)),
        }
    }
}
pub(super) fn compile(
    shapes: &Shapes,
    expr: &Expression,
    budget: &MemoryBudget,
) -> Option<Arc<RejectMask>> {
    let rule = Rule::bind(expr, shapes)?;
    let size = (shapes.len() + 1).div_ceil(64);
    let charge = budget.reserve(size * 8).ok()?;
    let mut words = vec![0; size];
    for i in 1..=shapes.len() {
        if rule.rejects(shapes.signature(i as u16)?) {
            words[i / 64] |= 1u64 << (i % 64);
        }
    }
    words.iter().any(|&w| w != 0).then(|| {
        Arc::new(RejectMask {
            words,
            _lease: charge,
        })
    })
}
