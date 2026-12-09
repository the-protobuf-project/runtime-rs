//! `create`, `update`, `update_output_only` and `upsert`: Go's `Create`, `Update` and
//! `UpdateOutputOnly`, and AIP-134's `allow_missing`. Each write mints a new etag; an update
//! merges its mask onto the stored record and checks the caller's etag in the same
//! transaction as the write.

use prost::Message;
use prost_reflect::{DynamicMessage, ReflectMessage};

use super::RecordsRepository;
use super::atomic::atomic;
use super::mask;
use crate::records::{core, key_of};
use crate::{Error, Result};

impl<M> RecordsRepository<M>
where
    M: ReflectMessage + Message + Default + Send + Sync + 'static,
{
    /// Runs `before_create`, mints the etag, stores the record, and returns it read back,
    /// audit times and generated key included, through `after_read`. A taken name or unique
    /// value is `AlreadyExists`. The name is the caller's: Go's adapter mints one from the
    /// resource pattern, which a generated service does here before calling.
    pub(super) async fn create_record(&self, m: &M) -> Result<M> {
        let inner = &self.inner;
        let mut m = inner.decode(&m.transcode_to_dynamic())?;
        if let Some(h) = &inner.hooks.before_create {
            m = h(m).await?;
        }
        let mut msg = m.transcode_to_dynamic();
        let (name, cols) = inner.names.create(&key_of(&inner.res, &msg)?)?;
        let pk = inner.res.pk().map(|c| c.field.as_str()).unwrap_or_default();
        if let (Some(pk), false) = (msg.descriptor().get_field_by_name(pk), name.is_empty()) {
            msg.set_field(&pk, prost_reflect::Value::String(name));
        }
        inner.shape.mint(&mut msg);
        inner.names.as_stored(&mut msg);
        let created = self.db.create(&inner.res, &msg);
        let stored = core::supplying(cols, created).await?.message;
        let key = key_of(&inner.res, &stored)?;
        inner.read(&self.db.get(&inner.res, &key).await?).await
    }

    /// `m` stored under its name whether or not a record is there, in one transaction: read the
    /// record (locked where the provider locks rows); when it is there, write every mutable
    /// field onto it as `update` with an empty mask does (its etag checked, `before_update`
    /// run); when it is not, create it as `create` does (`before_create` run). A writer
    /// creating it in between fails that create with `AlreadyExists`, and the upsert runs once
    /// more, finding the record. An etag on `m` needs the record there: `NotFound` otherwise.
    /// The name is required, as nothing can be found under a minted one. The result is read
    /// back after the commit.
    pub(super) async fn upsert_record(&self, m: &M) -> Result<M> {
        let input = m.transcode_to_dynamic();
        let key = key_of(&self.inner.res, &input)?;
        self.inner.named(&key)?;
        let key = match self.upsert_once(&input, &key).await {
            // Created by another writer since the read: it is there now, so this is an update.
            Err(Error::AlreadyExists) => self.upsert_once(&input, &key).await?,
            other => other?,
        };
        let inner = &self.inner;
        inner.read(&self.db.get(&inner.res, &key).await?).await
    }

    /// One attempt of [`upsert_record`](Self::upsert_record): the key it stored under.
    async fn upsert_once(&self, input: &DynamicMessage, key: &str) -> Result<String> {
        let inner = self.inner.clone();
        let fields = mask::plan(&inner.res.message, &[], &inner.shape.mutable)?;
        let (input, key) = (input.clone(), key.to_owned());
        atomic(&self.db, move |tx| {
            let (inner, input, fields, key) =
                (inner.clone(), input.clone(), fields.clone(), key.clone());
            async move {
                let want = inner.shape.etag_of(&input);
                match tx.get_for_update(&inner.res, &key).await {
                    Ok(stored) => {
                        let stored = inner.as_read(stored);
                        inner.shape.check(&stored, &want)?;
                        let mut merged = stored.clone();
                        mask::copy(&mut merged, &input, &fields);
                        if let Some(h) = &inner.hooks.before_update {
                            let next =
                                h(inner.decode(&stored)?, inner.decode(&merged)?, Vec::new())
                                    .await?;
                            merged = next.transcode_to_dynamic();
                        }
                        inner.shape.mint(&mut merged);
                        inner.names.as_stored(&mut merged);
                        tx.update(&inner.res, &merged).await?;
                        Ok(key)
                    }
                    Err(Error::NotFound) if !want.is_empty() => Err(Error::NotFound),
                    Err(Error::NotFound) => {
                        let mut m = inner.decode(&input)?;
                        if let Some(h) = &inner.hooks.before_create {
                            m = h(m).await?;
                        }
                        let mut msg = m.transcode_to_dynamic();
                        let key = key_of(&inner.res, &msg)?;
                        let (_, cols) = inner.names.create(inner.named(&key)?)?;
                        inner.shape.mint(&mut msg);
                        inner.names.as_stored(&mut msg);
                        core::supplying(cols, tx.create(&inner.res, &msg)).await?;
                        Ok(key)
                    }
                    Err(e) => Err(e),
                }
            }
        })
        .await
    }

    /// The masked write onto the stored record, in one transaction: read it (locked where the
    /// provider locks rows), check `m`'s etag, merge, run `before_update` (not for output-only
    /// writes, as in Go), mint the etag, write. The result is read back after the commit.
    pub(super) async fn update_record(&self, m: &M, paths: &[String], output: bool) -> Result<M> {
        let inner = self.inner.clone();
        let input = m.transcode_to_dynamic();
        let key = key_of(&inner.res, &input)?;
        inner.named(&key)?;
        let allowed = match output {
            true => &inner.shape.output,
            false => &inner.shape.mutable,
        };
        let fields = mask::plan(&inner.res.message, paths, allowed)?;
        let (paths, k) = (paths.to_vec(), key.clone());
        atomic(&self.db, move |tx| {
            let (inner, input, fields, paths, key) = (
                inner.clone(),
                input.clone(),
                fields.clone(),
                paths.clone(),
                k.clone(),
            );
            async move {
                let stored = inner.as_read(tx.get_for_update(&inner.res, &key).await?);
                inner.shape.check(&stored, &inner.shape.etag_of(&input))?;
                let mut merged = stored.clone();
                mask::copy(&mut merged, &input, &fields);
                if let (Some(h), false) = (&inner.hooks.before_update, output) {
                    let next = h(inner.decode(&stored)?, inner.decode(&merged)?, paths).await?;
                    merged = next.transcode_to_dynamic();
                }
                inner.shape.mint(&mut merged);
                inner.names.as_stored(&mut merged);
                tx.update(&inner.res, &merged).await.map(drop)
            }
        })
        .await?;
        let inner = &self.inner;
        inner.read(&self.db.get(&inner.res, &key).await?).await
    }
}
