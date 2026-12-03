use tokio_postgres::Row;
use tokio_postgres::types::{ToSql, Type};

use crate::core::errors::{ArgusError, ArgusResult};
use crate::db::session::{DbTx, map_pg_error};

/// Streams rows in bounded batches using a PostgreSQL wire-protocol `Portal` (`tx.bind` + `tx.query_portal`),
/// avoiding loading the entire result set into memory at once.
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
