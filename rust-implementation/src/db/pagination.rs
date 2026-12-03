use std::collections::HashSet;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use chrono::{DateTime, FixedOffset, NaiveDate};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use tokio_postgres::Row;
use tokio_postgres::types::{ToSql, Type};
use uuid::Uuid;

use crate::core::errors::{ArgusError, ArgusResult};

use super::quote_pg_column_ref;
use super::session::DbTx;

const CURSOR_VERSION: i64 = 1;
const TYPE_TAG_KEY: &str = "__argus_t__";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CursorDirection {
    Asc,
    Desc,
}

impl CursorDirection {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Asc => "asc",
            Self::Desc => "desc",
        }
    }

    pub fn parse(raw: &str) -> ArgusResult<Self> {
        match raw {
            "asc" => Ok(Self::Asc),
            "desc" => Ok(Self::Desc),
            _ => Err(ArgusError::configuration(
                "Invalid pagination cursor direction",
            )),
        }
    }
}

/// Typed keyset cursor scalar preserving exact wire formatting and Postgres parameter typing.
#[derive(Debug, Clone, PartialEq)]
pub enum CursorValue {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    String(String),
    DateTime(DateTime<FixedOffset>),
    Date(NaiveDate),
    Uuid(Uuid),
    Decimal(Decimal),
}

impl CursorValue {
    #[must_use]
    pub fn pg_type(&self) -> Type {
        match self {
            Self::Null => Type::TEXT,
            Self::Bool(_) => Type::BOOL,
            Self::Int(_) => Type::INT8,
            Self::Float(_) => Type::FLOAT8,
            Self::String(_) => Type::TEXT,
            Self::DateTime(_) => Type::TIMESTAMPTZ,
            Self::Date(_) => Type::DATE,
            Self::Uuid(_) => Type::UUID,
            Self::Decimal(_) => Type::TEXT,
        }
    }

    pub fn as_to_sql(&self) -> ArgusResult<Box<dyn ToSql + Sync + Send>> {
        match self {
            Self::Null => Err(ArgusError::configuration(
                "Keyset cursor columns must be non-null",
            )),
            Self::Bool(b) => Ok(Box::new(*b)),
            Self::Int(i) => Ok(Box::new(*i)),
            Self::Float(f) => Ok(Box::new(*f)),
            Self::String(s) => Ok(Box::new(s.clone())),
            Self::DateTime(dt) => Ok(Box::new(dt.with_timezone(&chrono::Utc))),
            Self::Date(d) => Ok(Box::new(*d)),
            Self::Uuid(u) => Ok(Box::new(*u)),
            Self::Decimal(dec) => Ok(Box::new(dec.to_string())),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct DecodedCursor {
    pub values: Vec<CursorValue>,
    pub direction: CursorDirection,
    pub directions: Vec<CursorDirection>,
}

#[derive(Debug, Clone)]
pub struct OrderSpec {
    pub column: String,
    pub direction: CursorDirection,
}

impl OrderSpec {
    #[must_use]
    pub fn new(column: impl Into<String>, direction: CursorDirection) -> Self {
        Self {
            column: column.into(),
            direction,
        }
    }
}

#[derive(Debug, Clone)]
pub struct KeysetPage<T> {
    pub items: Vec<T>,
    pub next_cursor: Option<String>,
    pub has_more: bool,
}

#[derive(Debug, Clone)]
pub struct OffsetPage<T> {
    pub items: Vec<T>,
    pub offset: i64,
    pub limit: i64,
    pub has_more: bool,
}

fn encode_cursor_value(val: &CursorValue) -> ArgusResult<Value> {
    match val {
        CursorValue::Null => Ok(Value::Null),
        CursorValue::Bool(b) => Ok(Value::Bool(*b)),
        CursorValue::Int(i) => Ok(json!(*i)),
        CursorValue::Float(f) => {
            if !f.is_finite() {
                return Err(ArgusError::configuration(
                    "Cursor float value must be finite",
                ));
            }
            Ok(json!(*f))
        }
        CursorValue::String(s) => Ok(Value::String(s.clone())),
        CursorValue::DateTime(dt) => {
            // Preserve exact two-key order: {"__argus_t__":"datetime","v":"..."}
            let mut m = Map::new();
            m.insert(
                TYPE_TAG_KEY.to_owned(),
                Value::String("datetime".to_owned()),
            );
            m.insert("v".to_owned(), Value::String(dt.to_rfc3339()));
            Ok(Value::Object(m))
        }
        CursorValue::Date(d) => {
            let mut m = Map::new();
            m.insert(TYPE_TAG_KEY.to_owned(), Value::String("date".to_owned()));
            m.insert(
                "v".to_owned(),
                Value::String(d.format("%Y-%m-%d").to_string()),
            );
            Ok(Value::Object(m))
        }
        CursorValue::Uuid(u) => {
            let mut m = Map::new();
            m.insert(TYPE_TAG_KEY.to_owned(), Value::String("uuid".to_owned()));
            m.insert("v".to_owned(), Value::String(u.hyphenated().to_string()));
            Ok(Value::Object(m))
        }
        CursorValue::Decimal(dec) => {
            let mut m = Map::new();
            m.insert(TYPE_TAG_KEY.to_owned(), Value::String("decimal".to_owned()));
            m.insert("v".to_owned(), Value::String(dec.to_string()));
            Ok(Value::Object(m))
        }
    }
}

fn decode_cursor_value(raw: &Value) -> ArgusResult<CursorValue> {
    match raw {
        Value::Null => Ok(CursorValue::Null),
        Value::Bool(b) => Ok(CursorValue::Bool(*b)),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(CursorValue::Int(i))
            } else if let Some(f) = n.as_f64() {
                Ok(CursorValue::Float(f))
            } else {
                Err(ArgusError::configuration("Invalid numeric cursor value"))
            }
        }
        Value::String(s) => Ok(CursorValue::String(s.clone())),
        Value::Object(map) => {
            if let Some(tag_val) = map.get(TYPE_TAG_KEY) {
                let tag = tag_val
                    .as_str()
                    .ok_or_else(|| ArgusError::configuration("Invalid typed cursor tag"))?;
                let val_str = map
                    .get("v")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| ArgusError::configuration("Invalid typed cursor value"))?;
                return match tag {
                    "datetime" => {
                        let dt = DateTime::parse_from_rfc3339(val_str).map_err(|_| {
                            ArgusError::configuration("Malformed typed cursor value")
                        })?;
                        Ok(CursorValue::DateTime(dt))
                    }
                    "date" => {
                        let d = NaiveDate::parse_from_str(val_str, "%Y-%m-%d").map_err(|_| {
                            ArgusError::configuration("Malformed typed cursor value")
                        })?;
                        Ok(CursorValue::Date(d))
                    }
                    "uuid" => {
                        let u = Uuid::parse_str(val_str).map_err(|_| {
                            ArgusError::configuration("Malformed typed cursor value")
                        })?;
                        Ok(CursorValue::Uuid(u))
                    }
                    "decimal" => {
                        let dec = val_str.parse::<Decimal>().map_err(|_| {
                            ArgusError::configuration("Malformed typed cursor value")
                        })?;
                        Ok(CursorValue::Decimal(dec))
                    }
                    other => Err(ArgusError::configuration(format!(
                        "Unsupported cursor value type tag {other:?}"
                    ))),
                };
            }
            Err(ArgusError::configuration("Unsupported object cursor value"))
        }
        Value::Array(_) => Err(ArgusError::configuration("Unsupported array cursor value")),
    }
}

#[derive(Serialize)]
struct WireCursor<'a> {
    v: i64,
    values: Vec<Value>,
    direction: CursorDirection,
    #[serde(skip_serializing_if = "Option::is_none")]
    directions: Option<&'a [CursorDirection]>,
}

/// Encodes keyset cursor values into canonical URL-safe unpadded Base64 JSON
/// matching `spec/conformance/keyset-pagination.vectors.json`.
pub fn encode_cursor(
    values: &[CursorValue],
    direction: CursorDirection,
    directions: Option<&[CursorDirection]>,
) -> ArgusResult<String> {
    if values.is_empty() {
        return Err(ArgusError::configuration(
            "Pagination cursor values must be non-empty",
        ));
    }
    if let Some(dirs) = directions
        && dirs.len() != values.len()
    {
        return Err(ArgusError::configuration(
            "directions length must match values length",
        ));
    }
    let encoded_vals: Vec<Value> = values
        .iter()
        .map(encode_cursor_value)
        .collect::<ArgusResult<_>>()?;
    let wire = WireCursor {
        v: CURSOR_VERSION,
        values: encoded_vals,
        direction,
        directions,
    };
    let raw_bytes = serde_json::to_vec(&wire).map_err(|e| {
        ArgusError::configuration(format!("Failed to serialize pagination cursor: {e}"))
    })?;
    Ok(URL_SAFE_NO_PAD.encode(raw_bytes))
}

/// Strictly decodes and validates a wire pagination cursor.
pub fn decode_cursor(cursor: &str) -> ArgusResult<DecodedCursor> {
    if cursor.is_empty() {
        return Err(ArgusError::configuration(
            "Pagination cursor must be non-empty",
        ));
    }
    if cursor.len() % 4 == 1 {
        return Err(ArgusError::configuration(
            "Invalid pagination cursor encoding",
        ));
    }
    let decoded_bytes = URL_SAFE_NO_PAD
        .decode(cursor.as_bytes())
        .map_err(|_| ArgusError::configuration("Invalid pagination cursor encoding"))?;

    let payload: Value = serde_json::from_slice(&decoded_bytes)
        .map_err(|_| ArgusError::configuration("Invalid pagination cursor encoding"))?;

    let obj = payload
        .as_object()
        .ok_or_else(|| ArgusError::configuration("Unsupported pagination cursor version"))?;

    // Reject booleans (`"v": true`) and non-1 versions.
    let v_ok = obj
        .get("v")
        .and_then(Value::as_i64)
        .is_some_and(|v| v == CURSOR_VERSION);
    if !v_ok {
        return Err(ArgusError::configuration(
            "Unsupported pagination cursor version",
        ));
    }

    let raw_values = obj
        .get("values")
        .and_then(Value::as_array)
        .filter(|a| !a.is_empty())
        .ok_or_else(|| {
            ArgusError::configuration("Pagination cursor values must be a non-empty list")
        })?;

    let dir_str = obj
        .get("direction")
        .and_then(Value::as_str)
        .ok_or_else(|| ArgusError::configuration("Invalid pagination cursor direction"))?;
    let direction = CursorDirection::parse(dir_str)?;

    let mut directions = Vec::new();
    if let Some(raw_dirs_val) = obj.get("directions") {
        let raw_dirs = raw_dirs_val
            .as_array()
            .ok_or_else(|| ArgusError::configuration("Invalid per-column cursor directions"))?;
        if raw_dirs.len() != raw_values.len() {
            return Err(ArgusError::configuration(
                "Invalid per-column cursor directions",
            ));
        }
        for d in raw_dirs {
            let s = d
                .as_str()
                .ok_or_else(|| ArgusError::configuration("Invalid per-column cursor direction"))?;
            directions.push(CursorDirection::parse(s)?);
        }
    }

    let values = raw_values
        .iter()
        .map(decode_cursor_value)
        .collect::<ArgusResult<Vec<_>>>()?;

    Ok(DecodedCursor {
        values,
        direction,
        directions,
    })
}

type TypedParam = (Box<dyn ToSql + Sync + Send>, Type);

fn placeholder_for_value(value: &CursorValue, param_idx: usize) -> String {
    match value {
        CursorValue::Decimal(_) => format!("${param_idx}::numeric"),
        _ => format!("${param_idx}"),
    }
}

fn build_lexicographic_seek(
    columns: &[&str],
    values: &[CursorValue],
    directions: &[CursorDirection],
    start_param: usize,
) -> ArgusResult<(String, Vec<TypedParam>)> {
    let mut params: Vec<TypedParam> = Vec::with_capacity(values.len());
    for v in values {
        params.push((v.as_to_sql()?, v.pg_type()));
    }

    let distinct: HashSet<CursorDirection> = directions.iter().copied().collect();
    if distinct.len() == 1 {
        let op = if directions[0] == CursorDirection::Asc {
            ">"
        } else {
            "<"
        };
        if columns.len() == 1 {
            let ph = placeholder_for_value(&values[0], start_param);
            return Ok((format!("{} {} {}", columns[0], op, ph), params));
        }
        let lhs = columns.join(", ");
        let rhs: Vec<String> = values
            .iter()
            .enumerate()
            .map(|(i, v)| placeholder_for_value(v, start_param + i))
            .collect();
        return Ok((format!("({lhs}) {op} ({})", rhs.join(", ")), params));
    }

    // Mixed directions: (col0 < $1) OR (col0 = $1 AND col1 > $2) ...
    let mut branches = Vec::with_capacity(columns.len());
    for (idx, (col, dir)) in columns.iter().zip(directions.iter()).enumerate() {
        let op = if *dir == CursorDirection::Asc {
            ">"
        } else {
            "<"
        };
        let mut parts = Vec::with_capacity(idx + 1);
        for (j, prev_col) in columns.iter().take(idx).enumerate() {
            let ph = placeholder_for_value(&values[j], start_param + j);
            parts.push(format!("{prev_col} = {ph}"));
        }
        let ph = placeholder_for_value(&values[idx], start_param + idx);
        parts.push(format!("{col} {op} {ph}"));
        branches.push(format!("({})", parts.join(" AND ")));
    }
    Ok((format!("({})", branches.join(" OR ")), params))
}

/// Executes keyset pagination against PostgreSQL (`limit + 1` probe, no `COUNT(*)`).
#[allow(clippy::too_many_arguments)]
pub async fn paginate_keyset<T, MapFn, ExtractFn>(
    tx: &DbTx<'_>,
    base_select_from: &str,
    where_clause: Option<&str>,
    base_params: &[(&(dyn ToSql + Sync), Type)],
    order_specs: &[OrderSpec],
    cursor: Option<&str>,
    limit: i64,
    mut map_row: MapFn,
    mut extract_cursor: ExtractFn,
) -> ArgusResult<KeysetPage<T>>
where
    MapFn: FnMut(&Row) -> ArgusResult<T>,
    ExtractFn: FnMut(&T) -> Vec<CursorValue>,
{
    if limit < 1 {
        return Err(
            ArgusError::configuration("limit must be >= 1").with_detail("limit", json!(limit))
        );
    }
    if order_specs.is_empty() {
        return Err(ArgusError::configuration(
            "order_specs must include at least one column",
        ));
    }

    let columns: Vec<String> = order_specs
        .iter()
        .map(|s| quote_pg_column_ref(&s.column))
        .collect::<ArgusResult<_>>()?;
    let column_refs: Vec<&str> = columns.iter().map(String::as_str).collect();
    let directions: Vec<CursorDirection> = order_specs.iter().map(|s| s.direction).collect();

    let mut where_parts: Vec<String> = Vec::new();
    if let Some(w) = where_clause
        && !w.trim().is_empty()
    {
        where_parts.push(format!("({w})"));
    }

    let mut owned_params: Vec<(Box<dyn ToSql + Sync + Send>, Type)> = Vec::new();
    if let Some(cur) = cursor {
        let decoded = decode_cursor(cur)?;
        if decoded.values.len() != columns.len() {
            return Err(
                ArgusError::configuration("Cursor arity does not match order_columns")
                    .with_detail("cursor_arity", json!(decoded.values.len()))
                    .with_detail("expected_arity", json!(columns.len())),
            );
        }
        if !decoded.directions.is_empty() && decoded.directions != directions {
            return Err(ArgusError::configuration(
                "Cursor directions do not match query order_columns",
            ));
        }
        if decoded.directions.is_empty() && decoded.direction != directions[0] {
            return Err(ArgusError::configuration(
                "Cursor direction does not match query direction",
            )
            .with_detail("cursor_direction", json!(decoded.direction.as_str()))
            .with_detail("query_direction", json!(directions[0].as_str())));
        }
        if decoded
            .values
            .iter()
            .any(|v| matches!(v, CursorValue::Null))
        {
            return Err(ArgusError::configuration(
                "Keyset cursor columns must be non-null",
            ));
        }

        let (seek_sql, seek_params) = build_lexicographic_seek(
            &column_refs,
            &decoded.values,
            &directions,
            base_params.len() + 1,
        )?;
        where_parts.push(seek_sql);
        owned_params = seek_params;
    }

    let order_by: Vec<String> = column_refs
        .iter()
        .zip(directions.iter())
        .map(|(col, dir)| format!("{col} {}", dir.as_str().to_ascii_uppercase()))
        .collect();
    let limit_param_idx = base_params.len() + owned_params.len() + 1;
    let fetch_limit = limit + 1;

    let mut sql = String::from(base_select_from);
    if !where_parts.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&where_parts.join(" AND "));
    }
    sql.push_str(" ORDER BY ");
    sql.push_str(&order_by.join(", "));
    sql.push_str(&format!(" LIMIT ${limit_param_idx}"));

    let mut all_params: Vec<(&(dyn ToSql + Sync), Type)> =
        Vec::with_capacity(base_params.len() + owned_params.len() + 1);
    all_params.extend_from_slice(base_params);
    for (boxed, ty) in &owned_params {
        all_params.push((&**boxed, ty.clone()));
    }
    all_params.push((&fetch_limit, Type::INT8));

    let rows = tx.query_typed(&sql, &all_params).await?;
    let has_more = (rows.len() as i64) > limit;
    let keep = (limit as usize).min(rows.len());
    let mut items = Vec::with_capacity(keep);
    for row in rows.iter().take(keep) {
        items.push(map_row(row)?);
    }

    let next_cursor = if has_more && !items.is_empty() {
        let vals = extract_cursor(items.last().expect("non-empty"));
        if vals.iter().any(|v| matches!(v, CursorValue::Null)) {
            return Err(ArgusError::configuration(
                "Keyset cursor columns must be non-null",
            ));
        }
        let distinct: HashSet<CursorDirection> = directions.iter().copied().collect();
        let dirs_opt = if distinct.len() > 1 {
            Some(directions.as_slice())
        } else {
            None
        };
        Some(encode_cursor(&vals, directions[0], dirs_opt)?)
    } else {
        None
    };

    Ok(KeysetPage {
        items,
        next_cursor,
        has_more,
    })
}

/// Executes classic `OFFSET` pagination (documented fallback for shallow pages only).
pub async fn paginate_offset<T, MapFn>(
    tx: &DbTx<'_>,
    base_select_from: &str,
    order_by_clause: &str,
    base_params: &[(&(dyn ToSql + Sync), Type)],
    offset: i64,
    limit: i64,
    mut map_row: MapFn,
) -> ArgusResult<OffsetPage<T>>
where
    MapFn: FnMut(&Row) -> ArgusResult<T>,
{
    if offset < 0 || limit < 1 {
        return Err(ArgusError::configuration(
            "offset must be >= 0 and limit must be >= 1",
        ));
    }
    let fetch_limit = limit + 1;
    let p_limit = base_params.len() + 1;
    let p_offset = base_params.len() + 2;
    let sql = format!(
        "{base_select_from} ORDER BY {order_by_clause} LIMIT ${p_limit} OFFSET ${p_offset}"
    );
    let mut all_params = Vec::with_capacity(base_params.len() + 2);
    all_params.extend_from_slice(base_params);
    all_params.push((&fetch_limit, Type::INT8));
    all_params.push((&offset, Type::INT8));

    let rows = tx.query_typed(&sql, &all_params).await?;
    let has_more = (rows.len() as i64) > limit;
    let keep = (limit as usize).min(rows.len());
    let mut items = Vec::with_capacity(keep);
    for row in rows.iter().take(keep) {
        items.push(map_row(row)?);
    }

    Ok(OffsetPage {
        items,
        offset,
        limit,
        has_more,
    })
}
