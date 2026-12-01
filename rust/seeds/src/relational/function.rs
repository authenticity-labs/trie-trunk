//! Aggregate functions in the shared dataset plan.
use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Aggregate {
    Count,
    CountDistinct,
    Sum,
    SumDistinct,
    Min,
    Max,
    Avg,
    AvgDistinct,
    BoolAnd,
    BoolOr,
}

impl Aggregate {
    pub(crate) fn distinct(self) -> Self {
        match self {
            Self::Count | Self::CountDistinct => Self::CountDistinct,
            // Repeating any input leaves an extremum or a Boolean fold unchanged.
            Self::Min | Self::Max | Self::BoolAnd | Self::BoolOr => self,
            Self::Sum | Self::SumDistinct => Self::SumDistinct,
            Self::Avg | Self::AvgDistinct => Self::AvgDistinct,
        }
    }

    pub(super) fn tracks_distinct(self) -> bool {
        matches!(self, Self::CountDistinct | Self::SumDistinct | Self::AvgDistinct)
    }

    pub(crate) const SQL_NAMES: &'static [(&'static str, Self)] = &[
        ("COUNT", Self::Count), ("SUM", Self::Sum), ("MIN", Self::Min), ("MAX", Self::Max),
        ("AVG", Self::Avg), ("EVERY", Self::BoolAnd), ("BOOL_AND", Self::BoolAnd), ("BOOL_OR", Self::BoolOr),
    ];

    pub(crate) fn from_sql(name: &str) -> Result<Self, String> {
        Self::SQL_NAMES.iter().find(|(sql, _)| name.eq_ignore_ascii_case(sql))
            .map(|(_, function)| *function).ok_or_else(|| format!("Unsupported aggregate {name}"))
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Count => "count",
            Self::CountDistinct => "count_distinct",
            Self::Sum => "sum",
            Self::SumDistinct => "sum_distinct",
            Self::Min => "min",
            Self::Max => "max",
            Self::Avg => "avg",
            Self::AvgDistinct => "avg_distinct",
            Self::BoolAnd => "bool_and",
            Self::BoolOr => "bool_or",
        }
    }

    pub(super) fn result(self, a: &Acc) -> Json {
        match self {
            Self::BoolAnd | Self::BoolOr => {
                if a.count == 0 {
                    return Json::Null;
                }
                let trues = a.sum.expect("nonempty boolean aggregate has a true count");
                let value = if self == Self::BoolAnd {
                    trues.cmp(Num::Uint(a.count.into())).is_eq()
                } else {
                    trues.cmp(Num::Int(0)).is_gt()
                };
                Json::Bool(value)
            }
            Self::CountDistinct => {
                json!({"$integer":a.distinct.as_ref().map_or(0,|s|s.len()).to_string()})
            }
            Self::Count => json!({"$integer":a.count.to_string()}),
            Self::Sum | Self::SumDistinct => a.sum.map(Num::json).unwrap_or(Json::Null),
            Self::Min => a.min.map(Num::json).unwrap_or(Json::Null),
            Self::Max => a.max.map(Num::json).unwrap_or(Json::Null),
            Self::Avg | Self::AvgDistinct => a
                .sum
                .filter(|_| a.count > 0)
                .map(|n| json!(n.float() / a.count as f64))
                .unwrap_or(Json::Null),
        }
    }
}
