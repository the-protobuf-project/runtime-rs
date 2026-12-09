//! `Driver::upsert` on the SQL backend, written once and run on every engine: SQLite
//! in-process, Postgres and MySQL in the live suite.

#![allow(dead_code)]

use super::orm::{int, new_book, text};
use super::orm_scenarios::{drop, table};
use database::Error;
use database::records::{DB, ListOptions};

/// `Driver::upsert` on one engine: one `INSERT ... ON CONFLICT` on Postgres and SQLite, steps
/// on MySQL. A missing row is created and a present one replaced, a unique title another row
/// holds is refused without touching either row, and racing upserts of one key all succeed.
pub async fn upsert(db: &DB) {
    let res = table(db).await;
    let out = db
        .upsert(&res, &new_book("books/dune", "Dune", 1965, 1))
        .await
        .unwrap();
    assert_eq!(text(&out.message, "title"), "Dune");
    db.upsert(&res, &new_book("books/dune", "Dune Messiah", 1969, 0))
        .await
        .unwrap();
    let got = db.get(&res, "books/dune").await.unwrap();
    assert_eq!(
        (text(&got, "title"), int(&got, "published_year")),
        ("Dune Messiah".to_owned(), 1969)
    );

    db.create(&res, &new_book("books/other", "Taken", 2000, 1))
        .await
        .unwrap();
    let clash = db
        .upsert(&res, &new_book("books/dune", "Taken", 1, 1))
        .await;
    assert!(matches!(clash, Err(Error::AlreadyExists)), "{clash:?}");
    let clash = db.upsert(&res, &new_book("books/new", "Taken", 1, 1)).await;
    assert!(matches!(clash, Err(Error::AlreadyExists)), "{clash:?}");
    let other = db.get(&res, "books/other").await.unwrap();
    assert_eq!(
        int(&other, "published_year"),
        2000,
        "the holder is untouched"
    );
    assert_eq!(
        text(&db.get(&res, "books/dune").await.unwrap(), "title"),
        "Dune Messiah"
    );

    let racers = (0..8).map(|i| {
        let (db, res) = (db.clone(), res.clone());
        async move {
            db.upsert(&res, &new_book("books/raced", &format!("Raced {i}"), i, 1))
                .await
        }
    });
    for raced in futures::future::join_all(racers).await {
        raced.expect("every racing upsert succeeds");
    }
    let all = ListOptions::default();
    assert_eq!(db.count(&res, &all).await.unwrap(), 3);
    drop(db, &res).await;
}
