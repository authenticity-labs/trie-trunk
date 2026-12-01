//! Relational operations over native rows produced by database operators.
use super::*;
use crate::{Error, Object, error};
use ciborium::Value as Data;
pub(crate) fn scalar(value: Data) -> Result<Json, Error> {
    Ok(match value {
        Data::Null => Json::Null,
        Data::Bytes(v) => json!({"$bytes":v}),
        Data::Bool(v) => v.into(),
        Data::Text(v) => v.into(),
        Data::Integer(v) => json!({"$integer":i128::from(v).to_string()}),
        Data::Float(v) => serde_json::Number::from_f64(v)
            .map(Json::Number)
            .ok_or_else(|| error("non-finite summary value"))?,
        Data::Array(v) => Json::Array(v.into_iter().map(scalar).collect::<Result<_, _>>()?),
        Data::Map(v) => {
            let reserved = v.iter().any(|(k, _)| {
                matches!(
                    k.as_text(),
                    Some("$bytes" | "$map" | "$integer" | "$absent")
                )
            });
            if !reserved && v.iter().all(|(k, _)| matches!(k, Data::Text(_))) {
                Json::Object(
                    v.into_iter()
                        .map(|(k, v)| {
                            let Data::Text(k) = k else { unreachable!() };
                            Ok((k, scalar(v)?))
                        })
                        .collect::<Result<_, Error>>()?,
                )
            } else {
                json!({"$map":v.into_iter().map(|(k,v)|Ok(vec![scalar(k)?,scalar(v)?])).collect::<Result<Vec<_>,Error>>()?})
            }
        }
        Data::Tag(tag, v) if tag == 2 || tag == 3 => {
            let Data::Bytes(b) = *v else {
                return Err(error("invalid wide summary integer"));
            };
            if b.len() > 16 {
                return Err(error("summary integer exceeds 128 bits"));
            }
            let n = b.into_iter().fold(0u128, |n, b| (n << 8) | u128::from(b));
            let text = if tag == 2 {
                n.to_string()
            } else {
                let n =
                    i128::try_from(n).map_err(|_| error("summary integer exceeds signed range"))?;
                (-1 - n).to_string()
            };
            json!({"$integer":text})
        }
        _ => return Err(error("unsupported summary value")),
    })
}

struct Values(serde_json::Map<String, Json>);
impl Row for Values {
    fn count(&self) -> Result<u64, String> {
        Ok(1)
    }
    fn scalar(&self, name: &str) -> Result<Option<Json>, String> {
        Ok(self.0.get(name).cloned())
    }
    fn values(&self) -> Result<Json, String> {
        Ok(Json::Object(self.0.clone()))
    }
    fn aggregate(
        &self,
        _: &str,
        _: &str,
    ) -> Result<(u64, Option<Num>, Option<Num>, Option<Num>), String> {
        Err("Expected a dataset row".into())
    }
}
pub(super) fn push(reducer: &mut Reducer, row: Object, evaluated: Option<&[bool]>) -> Result<(), Error> {
    let values = row
        .into_iter()
        .map(|(name, v)| Ok((name, scalar(v)?)))
        .collect::<Result<serde_json::Map<_, _>, Error>>()?;
    reducer.push_filtered_row(&Values(values), evaluated).map_err(error)
}
pub(super) fn native(v: &Json) -> Result<Data, Error> {
    if let Some(n) = v.get("$integer").and_then(Json::as_str) {
        return Ok(pil_codec::native_integer_text(n)?);
    }
    if let Some(b) = v.get("$bytes") {
        return Ok(Data::Bytes(
            serde_json::from_value(b.clone()).map_err(|e| error(e.to_string()))?,
        ));
    }
    if let Some(m) = v.get("$map").and_then(Json::as_array) {
        return Ok(Data::Map(
            m.iter()
                .map(|p| Ok((native(&p[0])?, native(&p[1])?)))
                .collect::<Result<_, Error>>()?,
        ));
    }
    Ok(match v {
        Json::Object(m) => Data::Map(
            m.iter()
                .map(|(k, v)| Ok((Data::Text(k.clone()), native(v)?)))
                .collect::<Result<_, Error>>()?,
        ),
        Json::Array(a) => Data::Array(a.iter().map(native).collect::<Result<_, _>>()?),
        _ => pil_codec::json_view::native_json(v)?,
    })
}

/// Expand and bind the output of any ordinary dataset before consuming rows.
pub fn prepare(plan: &Json, fields: &[String]) -> Result<Json, String> {
    let mut result = plan.clone();
    result["source"] = json!("dataset");
    let order = result.get("orderBy").cloned();
    let selection = result["relational"]["selection"]
        .as_array_mut()
        .ok_or("Missing dataset selection")?;
    if selection.is_empty() {
        selection.extend(
            fields
                .iter()
                .map(|field| json!({"field":field,"alias":field})),
        );
    }
    if let Some(order) = order {
        let field = order["field"].as_str().ok_or("Missing sort field")?;
        let visible = selection.len();
        let index = selection
            .iter()
            .position(|s| s["field"] == field)
            .unwrap_or_else(|| {
                selection.push(json!({"field":field,"alias":field}));
                visible
            });
        let desc = order["direction"] == "desc";
        result["result"] =
            json!({"visible":visible,"order":[{"column":index,"desc":desc,"nullsFirst":desc}]});
    }
    if result["distinctAll"] == true {
        result["relational"]["groupBy"] = json!(fields);
    }
    Ok(result)
}

/// Heap storage owned by a decoded native value.
pub fn value_bytes(v: &Data) -> usize {
    match v {
        Data::Text(v) => v.capacity(),
        Data::Bytes(v) => v.capacity(),
        Data::Array(a) => {
            a.capacity() * size_of::<Data>() + a.iter().map(value_bytes).sum::<usize>()
        }
        Data::Map(m) => {
            m.capacity() * size_of::<(Data, Data)>()
                + m.iter()
                    .map(|(k, v)| value_bytes(k) + value_bytes(v))
                    .sum::<usize>()
        }
        Data::Tag(_, v) => size_of::<Data>() + value_bytes(v),
        _ => 0,
    }
}

/// Evaluate a joined row without materializing the whole dataset when no
/// ordering or reduction is required. Keep projected native types intact.
pub(super) fn project(row: Object, plan: &Json) -> Result<Option<Object>, Error> {
    if let Some(predicate) = plan.get("predicate") {
        let values = row
            .iter()
            .map(|(name, v)| Ok((name.clone(), scalar(v.clone())?)))
            .collect::<Result<_, Error>>()?;
        if !matches_row(&Values(values), predicate).map_err(error)? {
            return Ok(None);
        }
    }
    let mut projected = Vec::new();
    for s in plan["relational"]["selection"]
        .as_array()
        .ok_or_else(|| error("Missing dataset projection"))?
    {
        if s["cast"].is_object() {
            return Err(error(
                "CAST on joined projections requires a bound Definition",
            ));
        }
        let field = s["field"]
            .as_str()
            .ok_or_else(|| error("Missing dataset field"))?;
        if let Some((_, value)) = row.iter().find(|(n, _)| n == field) {
            let alias = s["alias"]
                .as_str()
                .ok_or_else(|| error("Missing dataset alias"))?;
            projected.push((alias.to_owned(), value.clone()));
        }
    }
    Ok(Some(projected))
}
