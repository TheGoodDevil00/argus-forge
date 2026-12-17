use std::fmt::Write;
use std::pin::pin;

use tokio_postgres::binary_copy::BinaryCopyInWriter;
use tokio_postgres::types::{ToSql, Type};

use crate::core::errors::{ArgusError, ArgusResult};

use super::quote_pg_ident;
use super::session::{DbTx, map_pg_error};

const PG_MAX_BIND_PARAMS: usize = 32_767;

fn effective_chunk_size(requested: usize, num_cols: usize) -> ArgusResult<usize> {
    if requested < 1 {
        return Err(ArgusError::configuration("chunk_size must be >= 1"));
    }
    let safe_cols = num_cols.max(1);
    Ok(requested.min(PG_MAX_BIND_PARAMS / safe_cols).max(1))
}

/// Inserts rows in multi-row `INSERT INTO ... VALUES (...)` batches bounded by Postgres's 32,767 bind parameter limit.
pub async fn bulk_insert_chunks(
    tx: &DbTx<'_>,
    table: &str,
    columns: &[&str],
    types: &[Type],
    rows: &[Vec<&(dyn ToSql + Sync)>],
    chunk_size: usize,
) -> ArgusResult<usize> {
    if columns.is_empty() || columns.len() != types.len() {
        return Err(ArgusError::configuration(
            "columns and types must be non-empty and equal length",
        ));
    }
    if rows.is_empty() {
        return Ok(0);
    }
    let eff = effective_chunk_size(chunk_size, columns.len())?;
    let quoted_table = quote_pg_ident(table)?;
    let quoted_cols: Vec<String> = columns
        .iter()
        .map(|c| quote_pg_ident(c))
        .collect::<ArgusResult<_>>()?;
    let cols_sql = quoted_cols.join(", ");
    let mut total = 0usize;

    for chunk in rows.chunks(eff) {
        let mut sql = format!("INSERT INTO {quoted_table} ({cols_sql}) VALUES ");
        let mut params: Vec<(&(dyn ToSql + Sync), Type)> =
            Vec::with_capacity(chunk.len() * columns.len());
        let mut p_idx = 1usize;

        for (r_i, row) in chunk.iter().enumerate() {
            if row.len() != columns.len() {
                return Err(ArgusError::configuration("Row column count mismatch"));
            }
            if r_i > 0 {
                sql.push_str(", ");
            }
            sql.push('(');
            for (c_i, (val, ty)) in row.iter().zip(types.iter()).enumerate() {
                if c_i > 0 {
                    sql.push_str(", ");
                }
                let _ = write!(sql, "${p_idx}");
                p_idx += 1;
                params.push((*val, ty.clone()));
            }
            sql.push(')');
        }
        tx.execute_typed(&sql, &params).await?;
        total += chunk.len();
    }
    Ok(total)
}

/// Upserts rows in multi-row `INSERT ... ON CONFLICT (...) DO UPDATE / DO NOTHING` chunks.
#[allow(clippy::too_many_arguments)]
pub async fn bulk_upsert_chunks(
    tx: &DbTx<'_>,
    table: &str,
    columns: &[&str],
    types: &[Type],
    rows: &[Vec<&(dyn ToSql + Sync)>],
    conflict_columns: &[&str],
    update_columns: &[&str],
    chunk_size: usize,
) -> ArgusResult<usize> {
    if conflict_columns.is_empty() {
        return Err(ArgusError::configuration(
            "conflict_columns must be non-empty",
        ));
    }
    if columns.is_empty() || columns.len() != types.len() {
        return Err(ArgusError::configuration(
            "columns and types must be non-empty and equal length",
        ));
    }
    if rows.is_empty() {
        return Ok(0);
    }

    let eff = effective_chunk_size(chunk_size, columns.len())?;
    let quoted_table = quote_pg_ident(table)?;
    let quoted_cols: Vec<String> = columns
        .iter()
        .map(|c| quote_pg_ident(c))
        .collect::<ArgusResult<_>>()?;
    let cols_sql = quoted_cols.join(", ");
    let quoted_conflicts: Vec<String> = conflict_columns
        .iter()
        .map(|c| quote_pg_ident(c))
        .collect::<ArgusResult<_>>()?;
    let conflict_sql = quoted_conflicts.join(", ");
    let quoted_updates: Vec<String> = update_columns
        .iter()
        .map(|c| quote_pg_ident(c))
        .collect::<ArgusResult<_>>()?;
    let mut total = 0usize;

    for chunk in rows.chunks(eff) {
        let mut sql = format!("INSERT INTO {quoted_table} ({cols_sql}) VALUES ");
        let mut params: Vec<(&(dyn ToSql + Sync), Type)> =
            Vec::with_capacity(chunk.len() * columns.len());
        let mut p_idx = 1usize;

        for (r_i, row) in chunk.iter().enumerate() {
            if row.len() != columns.len() {
                return Err(ArgusError::configuration("Row column count mismatch"));
            }
            if r_i > 0 {
                sql.push_str(", ");
            }
            sql.push('(');
            for (c_i, (val, ty)) in row.iter().zip(types.iter()).enumerate() {
                if c_i > 0 {
                    sql.push_str(", ");
                }
                let _ = write!(sql, "${p_idx}");
                p_idx += 1;
                params.push((*val, ty.clone()));
            }
            sql.push(')');
        }

        if quoted_updates.is_empty() {
            let _ = write!(sql, " ON CONFLICT ({conflict_sql}) DO NOTHING");
        } else {
            let updates: Vec<String> = quoted_updates
                .iter()
                .map(|c| format!("{c} = EXCLUDED.{c}"))
                .collect();
            let _ = write!(
                sql,
                " ON CONFLICT ({conflict_sql}) DO UPDATE SET {}",
                updates.join(", ")
            );
        }

        tx.execute_typed(&sql, &params).await?;
        total += chunk.len();
    }
    Ok(total)
}

/// Streams records directly into PostgreSQL via binary `COPY ... FROM STDIN (FORMAT BINARY)`.
pub async fn copy_records_postgres(
    tx: &DbTx<'_>,
    table_name: &str,
    columns: &[&str],
    types: &[Type],
    rows: &[Vec<&(dyn ToSql + Sync)>],
    schema_name: Option<&str>,
) -> ArgusResult<u64> {
    if columns.is_empty() || columns.len() != types.len() {
        return Err(ArgusError::configuration(
            "columns and types must be non-empty and equal length for COPY",
        ));
    }
    let quoted_table = quote_pg_ident(table_name)?;
    let qualified = match schema_name {
        Some(s) if !s.is_empty() => format!("{}.{quoted_table}", quote_pg_ident(s)?),
        _ => quoted_table,
    };
    let quoted_cols: Vec<String> = columns
        .iter()
        .map(|c| quote_pg_ident(c))
        .collect::<ArgusResult<_>>()?;
    let stmt = format!(
        "COPY {qualified} ({}) FROM STDIN (FORMAT BINARY)",
        quoted_cols.join(", ")
    );
    let sink = tx.tx.copy_in(&stmt).await.map_err(map_pg_error)?;
    let mut writer = pin!(BinaryCopyInWriter::new(sink, types));
    for row in rows {
        writer
            .as_mut()
            .write(row.as_slice())
            .await
            .map_err(map_pg_error)?;
    }
    writer.finish().await.map_err(map_pg_error)
}
