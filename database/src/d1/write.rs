//! The statements a write is built from: an insert or an upsert from a message, and the key
//! predicate.

use prost_reflect::DynamicMessage;

use super::sql::{bind, placeholders, quote};
use super::wire::Statement;
use crate::records::{self, Resource, Row, core};
use crate::{Error, Result};

/// The statement that stores `msg`, and the columns it stores. A null column is left out
/// rather than bound: the endpoint binds text and NULL has none, and an omitted column is
/// NULL all the same.
pub(crate) fn insert(res: &Resource, msg: &DynamicMessage) -> Result<(Statement, Row)> {
    let mut cols = records::message_to_columns(res, msg)?;
    core::fill_managed(res, &mut cols, true);
    let (mut names, mut args) = (Vec::new(), Vec::new());
    for (name, v) in &cols {
        if let Some(text) = bind(v) {
            names.push(quote(name));
            args.push(text);
        }
    }
    if names.is_empty() {
        return Err(Error::Invalid(format!(
            "d1: {} has nothing to insert",
            res.name
        )));
    }
    let text = format!(
        "INSERT INTO {} ({}) VALUES ({})",
        quote(&res.table),
        names.join(", "),
        placeholders(names.len())
    );
    Ok((Statement::new(text, args), cols))
}

/// The statement that stores `msg` whether or not its record is there, in one SQLite
/// `INSERT ... ON CONFLICT (key) DO UPDATE`: on a conflict every column but those the
/// record's creation decided ([`core::overwrites_on_upsert`]) takes the new value, a null
/// one included. Returns the stored row, and the key it is under.
pub(crate) fn upsert(res: &Resource, msg: &DynamicMessage) -> Result<(Statement, String)> {
    let given = records::message_to_columns(res, msg)?;
    let (mut stmt, cols) = insert(res, msg)?;
    // A null is left out of the insert, so it is written as NULL rather than read back from
    // `excluded`, where a column default would stand in for it.
    let sets: Vec<String> = cols
        .iter()
        .filter(|(c, _)| core::overwrites_on_upsert(res, c, &given))
        .map(|(c, v)| match bind(v) {
            Some(_) => format!("{} = excluded.{}", quote(c), quote(c)),
            None => format!("{} = NULL", quote(c)),
        })
        .collect();
    let action = match sets.is_empty() {
        true => "NOTHING".to_owned(),
        false => format!("UPDATE SET {}", sets.join(", ")),
    };
    stmt.sql = format!(
        "{} ON CONFLICT ({}) DO {action} RETURNING *",
        stmt.sql,
        quote(&res.pk_column)
    );
    let key = cols
        .get(&res.pk_column)
        .map(records::Value::key_string)
        .unwrap_or_default();
    Ok((stmt, key))
}

pub(crate) fn by_key(res: &Resource) -> String {
    format!("{} = ?", quote(&res.pk_column))
}
