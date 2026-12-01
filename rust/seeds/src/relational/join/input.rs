//! Convert bound source projections to ordered cells for the hash join.
use super::*;
pub struct SeedRows {
    cursor: Cursor,
    batch: Option<OwnedBatchReader>,
    next: usize,
}
impl SeedRows {
    fn new(cursor: Cursor) -> Self {
        Self {
            cursor,
            batch: None,
            next: 0,
        }
    }
    pub(super) fn next(&mut self) -> Result<Option<Row>, Error> {
        if self
            .batch
            .as_ref()
            .is_none_or(|b| self.next == b.batch().len())
        {
            self.batch = None;
            let b = self.cursor.fetch(64)?;
            if b.is_empty() {
                return Ok(None);
            }
            self.batch = Some(b.into_reader());
            self.next = 0;
        }
        let view = self.batch.as_mut().unwrap().view(self.next)?;
        self.next += 1;
        (0..view.fields().count())
            .map(|i| crate::value::own(view.native_at(i)?))
            .collect::<Result<Row, _>>()
            .map(Some)
    }
}
/// A join input in its bound projection order.
pub enum Rows {
    Seeds(SeedRows),
    Objects(
        std::collections::VecDeque<(Vec<Cell>, MemoryLease)>,
        Arc<AtomicBool>,
    ),
}
impl Rows {
    pub fn seeds(cursor: Cursor) -> Self {
        Self::Seeds(SeedRows::new(cursor))
    }
    pub(super) fn cancellation(&self) -> Arc<AtomicBool> {
        match self {
            Self::Seeds(s) => s.cursor.cancellation(),
            Self::Objects(_, c) => c.clone(),
        }
    }
    pub(super) fn next(&mut self) -> Result<Option<Row>, Error> {
        match self {
            Self::Seeds(s) => s.next(),
            Self::Objects(s, _) => Ok(s.pop_front().map(|(r, _)| r)),
        }
    }
}
#[cfg(feature = "registration")]
pub struct ObjectInput {
    projection: crate::ObjectProjection,
    rows: std::collections::VecDeque<(Row, MemoryLease)>,
    budget: MemoryBudget,
}
#[cfg(feature = "registration")]
impl ObjectInput {
    pub fn new(
        definition: Arc<SeedDefinition>,
        query: &Query,
        budget: MemoryBudget,
    ) -> Result<Self, Error> {
        Ok(Self {
            projection: query.on_objects(definition)?,
            rows: Default::default(),
            budget,
        })
    }
    pub fn push(&mut self, object: Object) -> Result<(), Error> {
        let Some(row) = self.projection.select(&object)? else {
            return Ok(());
        };
        let bytes = 64
            + row
                .iter()
                .map(|v| {
                    size_of::<Cell>()
                        + match v {
                            Cell::Absent => 0,
                            Cell::Value(d) => value_bytes(d),
                        }
                })
                .sum::<usize>();
        self.rows.push_back((row, self.budget.reserve(bytes)?));
        Ok(())
    }
    pub fn finish(self) -> Rows {
        Rows::Objects(self.rows, Arc::default())
    }
}
