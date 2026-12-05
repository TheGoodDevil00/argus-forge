use tokio_postgres::Row;
use tokio_postgres::types::{ToSql, Type};
use uuid::Uuid;

use crate::core::errors::{ArgusError, ArgusResult};
use crate::db::session::{DbTx, map_pg_error};

/// Builds `DECLARE`, `FETCH`, and `CLOSE` SQL statements for PgBouncer-safe cursor streaming.
#[must_use]
pub fn build_cursor_sql(cursor_name: &str, sql: &str, batch_size: i32) -> (String, String, String) {
    (
        format!("DECLARE {cursor_name} NO SCROLL CURSOR FOR {sql}"),
        format!("FETCH {batch_size} FROM {cursor_name}"),
        format!("CLOSE {cursor_name}"),
    )
}

/// Streams rows in bounded batches using a PostgreSQL wire-protocol `Portal` (`tx.bind` + `tx.query_portal`),
/// or an unnamed-protocol `DECLARE`/`FETCH` server-side cursor when `disable_prepared_statements` is active
/// (PgBouncer transaction mode without prepared statement support), avoiding loading the entire result set into memory.
pub async fn stream_batches<T, MapFn, SinkFn>(
    tx: &DbTx<'_>,
    sql: &str,
    params: &[(&(dyn ToSql + Sync), Type)],
    batch_size: i32,
    mut map_row: MapFn,
    mut on_batch: SinkFn,
) -> ArgusResult<usize>
where
    MapFn: FnMut(&Row) -> ArgusResult<T>,
    SinkFn: AsyncFnMut(Vec<T>) -> ArgusResult<()>,
{
    if batch_size < 1 {
        return Err(ArgusError::configuration("batch_size must be >= 1"));
    }

    if tx.disable_prepared_statements {
        let uid = Uuid::new_v4().simple().to_string();
        let cursor_name = format!("argus_cur_{}", &uid[..16]);
        let (declare_sql, fetch_sql, close_sql) = build_cursor_sql(&cursor_name, sql, batch_size);

        tx.execute_typed(&declare_sql, params).await?;
        let mut total = 0usize;
        let loop_res: ArgusResult<usize> = async {
            loop {
                let rows = tx.query_typed(&fetch_sql, &[]).await?;
                if rows.is_empty() {
                    break;
                }
                let count = rows.len();
                let mut batch = Vec::with_capacity(count);
                for row in &rows {
                    batch.push(map_row(row)?);
                }
                on_batch(batch).await?;
                total += count;
                if (count as i32) < batch_size {
                    break;
                }
            }
            Ok(total)
        }
        .await;

        let _ = tx.batch_execute(&close_sql).await;
        return loop_res;
    }

    let types: Vec<Type> = params.iter().map(|(_, t)| t.clone()).collect();
    let vals: Vec<&(dyn ToSql + Sync)> = params.iter().map(|(v, _)| *v).collect();
    let stmt = tx
        .tx
        .prepare_typed(sql, &types)
        .await
        .map_err(map_pg_error)?;
    let portal = tx.tx.bind(&stmt, &vals).await.map_err(map_pg_error)?;

    let mut total = 0usize;
    loop {
        let rows = tx
            .tx
            .query_portal(&portal, batch_size)
            .await
            .map_err(map_pg_error)?;
        if rows.is_empty() {
            break;
        }
        let count = rows.len();
        let mut batch = Vec::with_capacity(count);
        for row in &rows {
            batch.push(map_row(row)?);
        }
        on_batch(batch).await?;
        total += count;
        if (count as i32) < batch_size {
            break;
        }
    }
    Ok(total)
}

/// Streams individual mapped rows via [`stream_batches`] in constant memory.
pub async fn stream_rows<T, MapFn, SinkFn>(
    tx: &DbTx<'_>,
    sql: &str,
    params: &[(&(dyn ToSql + Sync), Type)],
    batch_size: i32,
    map_row: MapFn,
    mut on_row: SinkFn,
) -> ArgusResult<usize>
where
    MapFn: FnMut(&Row) -> ArgusResult<T>,
    SinkFn: AsyncFnMut(T) -> ArgusResult<()>,
{
    stream_batches(tx, sql, params, batch_size, map_row, async |batch| {
        for item in batch {
            on_row(item).await?;
        }
        Ok(())
    })
    .await
}
