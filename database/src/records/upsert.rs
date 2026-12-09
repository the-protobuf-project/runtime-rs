//! [`Driver::upsert`] in steps, for a backend that cannot write it in one statement.

use prost_reflect::{DynamicMessage, ReflectMessage};

use super::{Driver, Resource, Value, WriteResult, key_of, message_to_columns};
use crate::{Error, Result};

/// [`Driver::upsert`] in steps, for a backend that cannot write it in one: `update`, then
/// `create` when there was nothing to update, then `update` again when a concurrent writer
/// created the record in between. Each step is atomic on its own; a record deleted between the
/// steps can come back. A create refused for a unique value another record holds stays
/// `AlreadyExists`. A generated column `msg` leaves empty keeps its stored value, read first.
pub async fn upsert_in_steps<D: Driver + ?Sized>(
    driver: &D,
    res: &Resource,
    msg: &DynamicMessage,
) -> Result<WriteResult> {
    let msg = &keep_generated(driver, res, msg).await?;
    match driver.update(res, msg).await {
        Err(Error::NotFound) => match driver.create(res, msg).await {
            Err(Error::AlreadyExists) => match driver.update(res, msg).await {
                Err(Error::NotFound) => Err(Error::AlreadyExists),
                other => other,
            },
            other => other,
        },
        other => other,
    }
}

/// `msg` with each generated column it leaves empty set from the stored record, if there is
/// one, so an update in steps keeps it as a one-step upsert does.
async fn keep_generated<D: Driver + ?Sized>(
    driver: &D,
    res: &Resource,
    msg: &DynamicMessage,
) -> Result<DynamicMessage> {
    let mut out = msg.clone();
    let given = message_to_columns(res, msg)?;
    let empty: Vec<_> = res
        .columns
        .iter()
        .filter(|c| c.generated.is_some() && !c.field.is_empty() && !c.primary_key)
        .filter(|c| given.get(&c.name).is_none_or(Value::is_empty))
        .collect();
    if empty.is_empty() {
        return Ok(out);
    }
    let stored = match driver.get(res, &key_of(res, msg)?).await {
        Ok(stored) => stored,
        Err(Error::NotFound) => return Ok(out),
        Err(e) => return Err(e),
    };
    for col in empty {
        if let Some(fd) = stored.descriptor().get_field_by_name(&col.field)
            && stored.has_field(&fd)
        {
            out.set_field(&fd, stored.get_field(&fd).into_owned());
        }
    }
    Ok(out)
}
