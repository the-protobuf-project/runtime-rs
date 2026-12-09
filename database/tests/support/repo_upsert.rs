//! AIP-134 `allow_missing`: `Repository::upsert`, creating a missing record and replacing a
//! present one in one transaction where the provider has them.

#![allow(dead_code)]

use database::Error;
use database::records::DB;
use database::repository::Repository;
use futures::FutureExt;
use futures::future::BoxFuture;

use super::articles::{Article, article};
use super::repo_suite::{paths, soft};
use crate::fails;

/// AIP-134 `allow_missing`: a missing record is created as `create` stores it, a present one
/// has every mutable field replaced as an empty-mask `update` does, its output-only fields and
/// create time kept. An etag guards as in `update`, and needs the record there.
pub fn upsert_creates_then_replaces(db: DB) -> BoxFuture<'static, ()> {
    async move {
        let repo = soft(&db).await;
        let mut m = article("a", "Alpha", 10);
        m.summary = Some("gone".into());
        let created = repo.upsert(&m).await.unwrap();
        assert_eq!((created.title.as_str(), created.pages), ("Alpha", 10));
        assert_eq!(created.etag.len(), 26, "an etag is minted");
        assert!(created.create_time.is_some());
        assert_eq!(repo.get("articles/a").await.unwrap(), created);

        repo.update_output_only(
            &Article {
                views: 7,
                ..article("a", "", 0)
            },
            &paths(&["views"]),
        )
        .await
        .unwrap();
        let input = Article {
            views: 1000,
            ..article("a", "Beta", 3)
        };
        let got = repo.upsert(&input).await.unwrap();
        assert_eq!(
            (got.title.as_str(), got.pages, got.summary.as_deref()),
            ("Beta", 3, None)
        );
        assert_eq!(got.views, 7, "an output-only field is the service's");
        assert_eq!(got.create_time, created.create_time);
        assert_ne!(got.etag, created.etag);
        assert_eq!(repo.get("articles/a").await.unwrap(), got);

        let stale = Article {
            etag: created.etag.clone(),
            ..article("a", "Gamma", 1)
        };
        fails!(repo.upsert(&stale).await, Error::Conflict);
        let current = Article {
            etag: got.etag.clone(),
            ..article("a", "Gamma", 1)
        };
        assert_eq!(repo.upsert(&current).await.unwrap().title, "Gamma");
        let guarded = Article {
            etag: "an etag".into(),
            ..article("missing", "X", 1)
        };
        fails!(repo.upsert(&guarded).await, Error::NotFound);
        let unnamed = Article {
            title: "X".into(),
            ..Default::default()
        };
        fails!(repo.upsert(&unnamed).await, Error::Invalid(_));
    }
    .boxed()
}

/// Racing upserts of one missing name leave one record. Each succeeds, or on MongoDB, whose
/// transactions refuse a concurrent write rather than wait for it, may report `Conflict`.
pub fn racing_upserts_of_one_name_all_succeed(db: DB) -> BoxFuture<'static, ()> {
    async move {
        let repo = std::sync::Arc::new(soft(&db).await);
        let racers = (0..6).map(|i| {
            let repo = repo.clone();
            async move { repo.upsert(&article("r", &format!("Raced {i}"), i)).await }
        });
        let mut won = 0;
        for raced in futures::future::join_all(racers).await {
            match raced {
                Ok(_) => won += 1,
                Err(Error::Conflict) if db.backend == "mongodb" => {}
                Err(e) => panic!("a racing upsert failed: {e:?}"),
            }
        }
        assert!(won > 0, "no racing upsert succeeded");
        let all = database::repository::ListInput::default();
        assert_eq!(repo.count(&all).await.unwrap(), 1);
    }
    .boxed()
}
