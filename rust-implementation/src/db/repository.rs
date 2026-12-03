use serde_json::json;
use tokio_postgres::Row;
use tokio_postgres::types::{ToSql, Type};

use crate::core::errors::{ArgusError, ArgusResult};

use super::session::DbTx;

/// Thin typed CRUD helper over [`DbTx`] matching Python's `AsyncRepository`.
#[derive(Debug, Clone)]
pub struct Repository {
    table: String,
    id_column: String,
    columns: String,
}

impl Repository {
    #[must_use]
    pub fn new(
        table: impl Into<String>,
        id_column: impl Into<String>,
        select_columns: &[&str],
    ) -> Self {
        Self {
            table: table.into(),
            id_column: id_column.into(),
            columns: if select_columns.is_empty() {
                "*".to_owned()
            } else {
                select_columns.join(", ")
            },
        }
    }

    pub async fn get<T, F>(
        &self,
        tx: &DbTx<'_>,
        id: (&(dyn ToSql + Sync), Type),
        map_row: F,
    ) -> ArgusResult<Option<T>>
    where
        F: FnOnce(&Row) -> ArgusResult<T>,
    {
        let sql = format!(
            "SELECT {} FROM {} WHERE {} = $1 LIMIT 1",
            self.columns, self.table, self.id_column
        );
        let row_opt = tx.query_opt_typed(&sql, &[id]).await?;
        row_opt.as_ref().map(map_row).transpose()
    }

    pub async fn get_or_raise<T, F>(
        &self,
        tx: &DbTx<'_>,
        id: (&(dyn ToSql + Sync), Type),
        map_row: F,
    ) -> ArgusResult<T>
    where
        F: FnOnce(&Row) -> ArgusResult<T>,
    {
        match self.get(tx, id, map_row).await? {
            Some(item) => Ok(item),
            None => Err(
                ArgusError::not_found(format!("{} record not found", self.table))
                    .with_detail("table", json!(self.table)),
            ),
        }
    }

    pub async fn exists(
        &self,
        tx: &DbTx<'_>,
        id: (&(dyn ToSql + Sync), Type),
    ) -> ArgusResult<bool> {
        let sql = format!(
            "SELECT 1 FROM {} WHERE {} = $1 LIMIT 1",
            self.table, self.id_column
        );
        let row_opt = tx.query_opt_typed(&sql, &[id]).await?;
        Ok(row_opt.is_some())
    }

    pub async fn delete_by_id(
        &self,
        tx: &DbTx<'_>,
        id: (&(dyn ToSql + Sync), Type),
    ) -> ArgusResult<u64> {
        let sql = format!("DELETE FROM {} WHERE {} = $1", self.table, self.id_column);
        tx.execute_counting_typed(&sql, &[id]).await
    }
}
