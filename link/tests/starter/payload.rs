//! The payload types of the starter against the descriptor set of the proto: the messages of
//! the package, and for each one the number and the type of every field.

use prost::Message;
use prost_reflect::{DescriptorPool, DynamicMessage, Kind, Value};
use prost_types::Duration;

use crate::acme::thermo::v1::{
    ConfigureReportingRequest, ConfigureReportingResponse, PublishReadingRequest,
    PublishReadingResponse, Reading, ReplayReadingsRequest, ReplayReadingsResponse,
};

/// What a field must be: its number, its type as the descriptor names it, and its value.
type Want = (u32, &'static str, Value);

fn reading() -> Reading {
    Reading {
        centi_celsius: -1234,
        uptime: Some(Duration {
            seconds: 3,
            nanos: 500_000_000,
        }),
    }
}

fn kind(k: Kind) -> String {
    match k {
        Kind::Sint32 => "sint32".into(),
        Kind::Int32 => "int32".into(),
        Kind::Message(m) => format!("message {}", m.full_name()),
        other => format!("{other:?}"),
    }
}

/// The nested message as the descriptor set decodes it.
fn nested(pool: &DescriptorPool, name: &str, m: &impl Message) -> Value {
    let d = pool.get_message_by_name(name).unwrap();
    Value::Message(DynamicMessage::decode(d, m.encode_to_vec().as_slice()).unwrap())
}

/// Decodes `bytes` with the descriptor of `name`: its fields are those of `wants`, the same
/// numbers and types, and what was encoded is what comes out.
fn check(pool: &DescriptorPool, name: &str, bytes: Vec<u8>, wants: Vec<Want>) {
    let d = pool
        .get_message_by_name(name)
        .unwrap_or_else(|| panic!("{name} is not in the set"));
    let mut numbers: Vec<u32> = d.fields().map(|f| f.number()).collect();
    numbers.sort_unstable();
    let mut mine: Vec<u32> = wants.iter().map(|w| w.0).collect();
    mine.sort_unstable();
    assert_eq!(
        numbers, mine,
        "{name}: the field numbers of the proto and of the type"
    );
    let m = DynamicMessage::decode(d.clone(), bytes.as_slice()).unwrap();
    assert!(
        m.unknown_fields().next().is_none(),
        "{name}: a field that the proto does not have"
    );
    for (number, want_kind, want) in wants {
        let f = d.get_field(number).unwrap();
        assert_eq!(kind(f.kind()), want_kind, "{name} field {number}: the type");
        assert_eq!(*m.get_field(&f), want, "{name} field {number}: the value");
    }
}

#[test]
fn every_message_of_the_proto_has_a_type_with_its_fields_numbers_and_types() {
    let Some(repo) = crate::repo::need(
        "every_message_of_the_proto_has_a_type_with_its_fields_numbers_and_types",
    ) else {
        return;
    };
    let set = std::fs::read(repo.join("examples/starter/thermo.binpb")).unwrap();
    let pool = DescriptorPool::decode(set.as_slice()).unwrap();
    let p = "acme.thermo.v1";
    let (r, dur) = (
        reading(),
        Duration {
            seconds: 0,
            nanos: 100_000_000,
        },
    );
    let dname = "message google.protobuf.Duration";
    let cases: Vec<(&str, Vec<u8>, Vec<Want>)> = vec![
        (
            "Reading",
            r.encode_to_vec(),
            vec![
                (1, "sint32", Value::I32(-1234)),
                (
                    2,
                    dname,
                    nested(
                        &pool,
                        "google.protobuf.Duration",
                        r.uptime.as_ref().unwrap(),
                    ),
                ),
            ],
        ),
        (
            "PublishReadingRequest",
            PublishReadingRequest {
                reading: Some(r.clone()),
            }
            .encode_to_vec(),
            vec![(
                1,
                "message acme.thermo.v1.Reading",
                nested(&pool, "acme.thermo.v1.Reading", &r),
            )],
        ),
        (
            "PublishReadingResponse",
            PublishReadingResponse {}.encode_to_vec(),
            vec![],
        ),
        (
            "ConfigureReportingRequest",
            ConfigureReportingRequest {
                interval: Some(dur),
            }
            .encode_to_vec(),
            vec![(1, dname, nested(&pool, "google.protobuf.Duration", &dur))],
        ),
        (
            "ConfigureReportingResponse",
            ConfigureReportingResponse {
                interval: Some(dur),
            }
            .encode_to_vec(),
            vec![(1, dname, nested(&pool, "google.protobuf.Duration", &dur))],
        ),
        (
            "ReplayReadingsRequest",
            ReplayReadingsRequest { count: -7 }.encode_to_vec(),
            vec![(1, "int32", Value::I32(-7))],
        ),
        (
            "ReplayReadingsResponse",
            ReplayReadingsResponse {
                reading: Some(r.clone()),
            }
            .encode_to_vec(),
            vec![(
                1,
                "message acme.thermo.v1.Reading",
                nested(&pool, "acme.thermo.v1.Reading", &r),
            )],
        ),
    ];
    let in_package = pool
        .all_messages()
        .filter(|m| m.package_name() == p)
        .count();
    assert_eq!(
        in_package,
        cases.len(),
        "the messages of {p} in the set and the types here"
    );
    for (name, bytes, wants) in cases {
        check(&pool, &format!("{p}.{name}"), bytes, wants);
    }
}
