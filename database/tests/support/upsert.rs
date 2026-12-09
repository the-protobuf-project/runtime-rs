//! The `Driver::upsert` case every records provider runs, over the `Book` fixture.

#![allow(dead_code)]

use database::records::Resource;

use super::{book, string_field};

/// What `Driver::upsert` promises on every backend, over `res` (the `Book` columns, its table
/// made and empty): a missing record is created, a present one replaced whole with its create
/// time kept, a unique value another record holds refused, and racing upserts of one missing
/// record all succeed, leaving one record.
pub async fn upsert(db: &database::records::DB, res: &Resource) {
    use database::Error;
    use prost_reflect::Value as P;

    let mut first = book("up", "Upserted", 100);
    first.set_field_by_name("subtitle", P::String("first".into()));
    assert!(!db.upsert(res, &first).await.unwrap().pending);
    let created = db.get(res, "books/up").await.unwrap();
    assert_eq!(string_field(&created, "title"), "Upserted");
    assert_eq!(string_field(&created, "subtitle"), "first");
    let created_at = created
        .get_field_by_name("create_time")
        .map(|v| v.into_owned());
    assert!(created_at.is_some(), "a created record has its create time");

    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    let out = db
        .upsert(res, &book("up", "Upserted again", 200))
        .await
        .unwrap();
    assert_eq!(string_field(&out.message, "title"), "Upserted again");
    let got = db.get(res, "books/up").await.unwrap();
    assert_eq!(string_field(&got, "title"), "Upserted again");
    assert_eq!(got.get_field_by_name("pages").unwrap().as_i32(), Some(200));
    assert!(
        !got.has_field_by_name("subtitle"),
        "a field the upsert leaves unset is cleared, as update clears it"
    );
    assert_eq!(
        got.get_field_by_name("create_time").map(|v| v.into_owned()),
        created_at,
        "the create time is the first write's"
    );

    db.create(res, &book("other", "Taken", 1)).await.unwrap();
    assert!(matches!(
        db.upsert(res, &book("up", "Taken", 3)).await,
        Err(Error::AlreadyExists)
    ));
    let kept = db.get(res, "books/up").await.unwrap();
    assert_eq!(string_field(&kept, "title"), "Upserted again");
    assert!(matches!(
        db.upsert(res, &book("new", "Taken", 3)).await,
        Err(Error::AlreadyExists)
    ));
    assert!(!db.exists(res, "books/new").await.unwrap());

    let racers = (0..8).map(|i| {
        let (db, res) = (db.clone(), res.clone());
        async move {
            db.upsert(&res, &book("raced", &format!("Raced {i}"), i))
                .await
        }
    });
    for raced in futures::future::join_all(racers).await {
        raced.expect("every racing upsert succeeds");
    }
    assert!(db.exists(res, "books/raced").await.unwrap());
    let all = database::records::ListOptions::default();
    assert_eq!(db.count(res, &all).await.unwrap(), 3, "up, other and raced");
}
