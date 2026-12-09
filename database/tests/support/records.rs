//! A `Book` resource for the record-store tests: every column kind, an optional field, a
//! unique column and audit timestamps, built from descriptors so no protoc is needed.

#![allow(dead_code)]

use database::records::{Column, Kind, Resource, Value};
use prost_reflect::{DescriptorPool, DynamicMessage, MessageDescriptor};
use prost_types::field_descriptor_proto::{Label, Type};
use prost_types::{
    DescriptorProto, EnumDescriptorProto, EnumValueDescriptorProto, FieldDescriptorProto,
    FileDescriptorProto, OneofDescriptorProto,
};

fn field(name: &str, number: i32, ty: Type) -> FieldDescriptorProto {
    FieldDescriptorProto {
        name: Some(name.into()),
        number: Some(number),
        label: Some(Label::Optional as i32),
        r#type: Some(ty as i32),
        json_name: Some(name.into()),
        ..Default::default()
    }
}

/// `test.v1.Book`: `name` (key), `title` (unique), `pages` int32, `price` double, `in_print`
/// bool, `cover` bytes, `status` enum, `subtitle` optional string, `isbn` uint64,
/// `create_time` and `update_time` Timestamps.
pub fn book_descriptor() -> MessageDescriptor {
    static BOOK: std::sync::OnceLock<MessageDescriptor> = std::sync::OnceLock::new();
    BOOK.get_or_init(build_book).clone()
}

fn build_book() -> MessageDescriptor {
    let mut pool = DescriptorPool::new();
    let ts = DescriptorPool::global()
        .get_file_by_name("google/protobuf/timestamp.proto")
        .expect("prost-reflect carries the well-known types");
    pool.add_file_descriptor_proto(ts.file_descriptor_proto().clone())
        .unwrap();
    let message_field = |name: &str, number| FieldDescriptorProto {
        type_name: Some(".google.protobuf.Timestamp".into()),
        ..field(name, number, Type::Message)
    };
    let book = DescriptorProto {
        name: Some("Book".into()),
        field: vec![
            field("name", 1, Type::String),
            field("title", 2, Type::String),
            field("pages", 3, Type::Int32),
            field("price", 4, Type::Double),
            field("in_print", 5, Type::Bool),
            field("cover", 6, Type::Bytes),
            FieldDescriptorProto {
                type_name: Some(".test.v1.Status".into()),
                ..field("status", 7, Type::Enum)
            },
            FieldDescriptorProto {
                oneof_index: Some(0),
                proto3_optional: Some(true),
                ..field("subtitle", 8, Type::String)
            },
            field("isbn", 9, Type::Uint64),
            message_field("create_time", 10),
            message_field("update_time", 11),
        ],
        oneof_decl: vec![OneofDescriptorProto {
            name: Some("_subtitle".into()),
            ..Default::default()
        }],
        ..Default::default()
    };
    let status = EnumDescriptorProto {
        name: Some("Status".into()),
        value: ["STATUS_UNSPECIFIED", "DRAFT", "PUBLISHED"]
            .iter()
            .enumerate()
            .map(|(i, n)| EnumValueDescriptorProto {
                name: Some((*n).into()),
                number: Some(i as i32),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    pool.add_file_descriptor_proto(FileDescriptorProto {
        name: Some("test/v1/book.proto".into()),
        package: Some("test.v1".into()),
        dependency: vec!["google/protobuf/timestamp.proto".into()],
        message_type: vec![book],
        enum_type: vec![status],
        syntax: Some("proto3".into()),
        ..Default::default()
    })
    .unwrap();
    pool.get_message_by_name("test.v1.Book").unwrap()
}

/// The `Book` resource, in table `books`, keyed by `name`; `subtitle` is nullable, `title`
/// unique, the two times are audit columns the driver fills, and free text searches
/// `subtitle` and `title`.
pub fn books() -> Resource {
    Resource {
        search: vec!["subtitle".into(), "title".into()],
        ..book_columns()
    }
}

fn book_columns() -> Resource {
    let mut create = Column::new("create_time", Kind::Timestamp).sql_type("TIMESTAMPTZ");
    create.auto_create = true;
    let mut update = Column::new("update_time", Kind::Timestamp).sql_type("TIMESTAMPTZ");
    update.auto_update = true;
    Resource::new(
        book_descriptor(),
        "books",
        "name",
        vec![
            Column::new("name", Kind::String)
                .primary_key()
                .sql_type("VARCHAR(255)"),
            Column::new("title", Kind::String)
                .not_null()
                .unique()
                .sql_type("VARCHAR(255)"),
            Column::new("pages", Kind::Int)
                .not_null()
                .sql_type("INTEGER"),
            Column::new("price", Kind::Float)
                .not_null()
                .sql_type("DOUBLE PRECISION"),
            Column::new("in_print", Kind::Bool)
                .not_null()
                .sql_type("BOOLEAN"),
            Column::new("cover", Kind::Bytes)
                .not_null()
                .sql_type("BYTEA"),
            Column::new("status", Kind::Enum)
                .not_null()
                .sql_type("INTEGER"),
            Column::new("subtitle", Kind::String).sql_type("VARCHAR(255)"),
            Column::new("isbn", Kind::Uint)
                .not_null()
                .sql_type("BIGINT"),
            create,
            update,
        ],
    )
}

/// A book named `books/<id>`, titled `title`, of `pages` pages.
pub fn book(id: &str, title: &str, pages: i32) -> DynamicMessage {
    let mut m = DynamicMessage::new(book_descriptor());
    m.set_field_by_name("name", prost_reflect::Value::String(format!("books/{id}")));
    m.set_field_by_name("title", prost_reflect::Value::String(title.into()));
    m.set_field_by_name("pages", prost_reflect::Value::I32(pages));
    m.set_field_by_name("price", prost_reflect::Value::F64(9.5));
    m.set_field_by_name("in_print", prost_reflect::Value::Bool(true));
    m.set_field_by_name("cover", prost_reflect::Value::Bytes(b"png".to_vec().into()));
    m.set_field_by_name("status", prost_reflect::Value::EnumNumber(2));
    m.set_field_by_name("isbn", prost_reflect::Value::U64(9_780_441_013_593));
    m
}

/// A field of `m`, as a record-store [`Value`] would hold it, for assertions.
pub fn string_field(m: &DynamicMessage, name: &str) -> String {
    m.get_field_by_name(name)
        .and_then(|v| v.as_str().map(str::to_owned))
        .unwrap_or_default()
}

/// Whether `v` is null.
pub fn is_null(v: Option<&Value>) -> bool {
    matches!(v, Some(Value::Null))
}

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
