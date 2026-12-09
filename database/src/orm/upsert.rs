//! `upsert` on SQL: one statement where the dialect can say it without touching another
//! record, steps where it cannot.

use prost_reflect::DynamicMessage;
use sea_query::{Alias, OnConflict, Query};

use super::Dialect;
use super::driver::SqlDriver;
use super::engine::Engine;
use crate::records::{self, Resource, Value, WriteResult, core};
use crate::{Error, Result};

impl<E: Engine> SqlDriver<E> {
    /// One `INSERT ... ON CONFLICT (key) DO UPDATE ... RETURNING *` on Postgres and SQLite, so
    /// no writer lands between finding the record and writing it. MySQL's `ON DUPLICATE KEY`
    /// fires on any unique key, which would overwrite another record holding a unique value,
    /// so MySQL writes in steps ([`records::upsert_in_steps`]).
    pub(super) async fn upsert_row(
        &self,
        res: &Resource,
        msg: &DynamicMessage,
    ) -> Result<WriteResult> {
        if E::DIALECT == Dialect::MySql {
            return records::upsert_in_steps(self, res, msg).await;
        }
        let given = records::message_to_columns(res, msg)?;
        let mut cols = given.clone();
        core::fill_managed(res, &mut cols, true);
        // From the filled row: a generated key the message left empty is in it now.
        let key = cols
            .get(&res.pk_column)
            .map(Value::key_string)
            .unwrap_or_default();
        let overwrite: Vec<Alias> = cols
            .keys()
            .filter(|c| core::overwrites_on_upsert(res, c, &given))
            .map(Alias::new)
            .collect();
        let (names, vals): (Vec<_>, Vec<_>) = self.values(res, &cols)?.into_iter().unzip();
        let mut on = OnConflict::column(Alias::new(&res.pk_column));
        if overwrite.is_empty() {
            on.do_nothing();
        } else {
            on.update_columns(overwrite);
        }
        let mut q = Query::insert();
        q.into_table(self.table(res)).columns(names);
        q.values(vals).map_err(|e| Error::Invalid(e.to_string()))?;
        q.on_conflict(on).returning_all();
        let rows = self.conn.fetch(self.sql(&q)).await?;
        // What is stored: on a conflict, the create time and generated key the record kept.
        match Self::decode(res, &rows)?.first() {
            Some(row) => Ok(WriteResult::done(records::columns_to_message(res, row)?)),
            // DO NOTHING returns no row: the record was there and nothing was to change.
            None => Ok(WriteResult::done(self.read(res, &key, false).await?)),
        }
    }
}
