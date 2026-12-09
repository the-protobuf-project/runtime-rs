//! [`Driver`] over MongoDB: CRUD on one collection per resource, keyed by `_id`. Go's
//! `Create`..`List` in `mongodb/driver.go`.

use bson::Bson;
use bson::doc;
use mongodb::options::{FindOptions, ReturnDocument};
use prost_reflect::DynamicMessage;

use super::MongoDriver;
use super::codec::{from_document, key_bson, key_string, to_document};
use super::driver::exec;
use super::error::{backend, write};
use super::filter::{parse_filter, sort_of};
use crate::records::{
    Driver, ListOptions, ListResult, Resource, WriteResult, columns_to_message, core, key_of,
    message_to_columns,
};
use crate::{Error, Result};

#[async_trait::async_trait]
impl Driver for MongoDriver {
    /// Inserts `msg`; a taken key or unique value, one write exception either way, is
    /// `AlreadyExists`. Returns what the driver filled in: a generated key, the audit times.
    async fn create(&self, res: &Resource, msg: &DynamicMessage) -> Result<WriteResult> {
        let coll = self.collection(res)?;
        let mut cols = message_to_columns(res, msg)?;
        core::fill_managed(res, &mut cols, true);
        let doc = to_document(res, &cols)?;
        exec!(self, coll.insert_one(doc))
            .map_err(|e| write(format!("cannot insert into {}", res.table), e))?;
        Ok(WriteResult::done(columns_to_message(res, &cols)?))
    }

    async fn get(&self, res: &Resource, key: &str) -> Result<DynamicMessage> {
        let coll = self.collection(res)?;
        let found = exec!(self, coll.find_one(doc! { "_id": key_bson(res, key) }))
            .map_err(|e| backend(format!("cannot read {key}"), e))?;
        from_document(res, found.ok_or(Error::NotFound)?)
    }

    /// Replaces the document whole rather than `$set`ting the columns present: the contract
    /// says update overwrites, and a field cleared in `msg` must not survive.
    async fn update(&self, res: &Resource, msg: &DynamicMessage) -> Result<WriteResult> {
        let coll = self.collection(res)?;
        let key = key_of(res, msg)?;
        let mut cols = message_to_columns(res, msg)?;
        core::fill_managed(res, &mut cols, false);
        let doc = to_document(res, &cols)?;
        let replaced = exec!(
            self,
            coll.replace_one(doc! { "_id": key_bson(res, &key) }, doc)
        )
        .map_err(|e| write(format!("cannot update {key}"), e))?;
        if replaced.matched_count == 0 {
            return Err(Error::NotFound);
        }
        Ok(WriteResult::done(columns_to_message(res, &cols)?))
    }

    /// One `update_one` with `upsert`: `$set` writes every column as `update` would, and
    /// `$setOnInsert` the ones only a create writes (the create time, a generated key), so
    /// the server decides whether the document was there and no writer lands in between.
    async fn upsert(&self, res: &Resource, msg: &DynamicMessage) -> Result<WriteResult> {
        let coll = self.collection(res)?;
        let given = message_to_columns(res, msg)?;
        let mut cols = given.clone();
        core::fill_managed(res, &mut cols, true);
        let mut set = to_document(res, &cols)?;
        // The filled row's key: a generated one the message left empty is in it now.
        let id = set.remove("_id").unwrap_or(Bson::Null);
        let key = key_string(&id);
        let mut on_insert = bson::Document::new();
        for col in cols.keys() {
            if col != &res.pk_column
                && !core::overwrites_on_upsert(res, col, &given)
                && let Some(v) = set.remove(col)
            {
                on_insert.insert(col.clone(), v);
            }
        }
        let mut update = doc! { "$set": set };
        if !on_insert.is_empty() {
            update.insert("$setOnInsert", on_insert);
        }
        // Two upserts inserting one missing `_id` at once: the loser's duplicate key is the
        // winner's document, which a second try updates.
        let mut retried = false;
        let stored = loop {
            let filter = doc! { "_id": id.clone() };
            let found = exec!(
                self,
                coll.find_one_and_update(filter, update.clone())
                    .upsert(true)
                    .return_document(ReturnDocument::After)
            )
            .map_err(|e| write(format!("cannot upsert {key}"), e));
            match found {
                Err(Error::AlreadyExists) if !retried => retried = true,
                other => break other?,
            }
        };
        Ok(WriteResult::done(from_document(
            res,
            stored.ok_or(Error::NotFound)?,
        )?))
    }

    async fn delete(&self, res: &Resource, key: &str) -> Result<()> {
        let coll = self.collection(res)?;
        let deleted = exec!(self, coll.delete_one(doc! { "_id": key_bson(res, key) }))
            .map_err(|e| write(format!("cannot delete {key}"), e))?;
        if deleted.deleted_count == 0 {
            return Err(Error::NotFound);
        }
        Ok(())
    }

    /// Server-side filtering, ordering and paging with [`core`] offset tokens; a page past
    /// `omit_total` reads one extra document to learn whether another follows.
    async fn list(&self, res: &Resource, opts: &ListOptions) -> Result<ListResult> {
        let coll = self.collection(res)?;
        let filter = parse_filter(res, opts)?;
        let total = if opts.omit_total {
            core::NO_TOTAL
        } else {
            self.count_filter(res, &coll, filter.clone()).await?
        };
        let limit = core::page_size(opts.page_size);
        let offset = core::decode_token(&opts.page_token);
        let find = FindOptions::builder()
            .sort(sort_of(res, &opts.order_by))
            .limit(core::fetch_limit(limit, opts.omit_total))
            .skip((offset > 0).then_some(offset as u64))
            .build();
        let docs = self
            .find(&coll, filter, Some(find))
            .await
            .map_err(|e| backend(format!("cannot list {}", res.table), e))?;
        let items = docs
            .into_iter()
            .map(|d| from_document(res, d))
            .collect::<Result<Vec<_>>>()?;
        let (items, next_page_token) =
            core::trim_page(items, offset, limit, total, opts.omit_total);
        Ok(ListResult {
            items,
            next_page_token,
            total,
        })
    }

    async fn count(&self, res: &Resource, opts: &ListOptions) -> Result<i64> {
        let coll = self.collection(res)?;
        let filter = parse_filter(res, opts)?;
        self.count_filter(res, &coll, filter).await
    }

    /// Projects nothing but `_id`, so the answer costs an index lookup, not a document.
    async fn exists(&self, res: &Resource, key: &str) -> Result<bool> {
        let coll = self.collection(res)?;
        let found = exec!(
            self,
            coll.find_one(doc! { "_id": key_bson(res, key) })
                .projection(doc! { "_id": 1 })
        )
        .map_err(|e| backend(format!("cannot check {key}"), e))?;
        Ok(found.is_some())
    }
}
