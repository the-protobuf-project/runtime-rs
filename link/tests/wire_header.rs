//! Every drop reason of the packet parser, and the message headers.

use link::wire::{DropReason, Header, append_header, kind, parse, parse_header};

fn drop_of(b: &[u8]) -> DropReason {
    parse(b).unwrap_err()
}

#[test]
fn every_drop_reason_of_the_parser() {
    assert_eq!(drop_of(&[]), DropReason::EmptyFrame);
    assert_eq!(drop_of(&[0x40, 0, 0]), DropReason::BadFormat);
    assert_eq!(drop_of(&[0x30, 0, 0]), DropReason::BadType);
    assert_eq!(drop_of(&[0x14, 0x10, 0]), DropReason::ReservedFlag);
    assert_eq!(drop_of(&[0x10, 0x10]), DropReason::Truncated);
    assert_eq!(drop_of(&[0x21, 0x10, 0, 0x80]), DropReason::Truncated);
    assert_eq!(drop_of(&[0x11, 0x10, 0, 0x80, 0x00]), DropReason::BadVarint);
    assert_eq!(drop_of(&[0x11, 0x10, 0, 0x00, 0x00]), DropReason::BadVarint); // total_len 0
    assert_eq!(drop_of(&[0x11, 0x10, 0, 0x05]), DropReason::BadFragment); // offset 5, no byte
    assert_eq!(drop_of(&[0x24, 0x10, 0]), DropReason::ReservedFlag);
    assert_eq!(drop_of(&[0x21, 0x10, 0, 0x00]), DropReason::BadVarint); // progress offset 0
    assert_eq!(drop_of(&[0x21, 0x11, 0, 0x05]), DropReason::ReservedFlag); // progress with a status
}

#[test]
fn headers_round_trip_and_refuse() {
    let cases = [
        (
            kind::PUBLISH,
            Header {
                id: 32,
                ..Header::default()
            },
            &b"p"[..],
        ),
        (
            kind::REQUEST,
            Header {
                id: 16383,
                call_id: 9,
                deadline_ms: 2_097_151,
                ..Header::default()
            },
            b"q",
        ),
        (
            kind::REPLY,
            Header {
                call_id: 65535,
                status: 4,
                ..Header::default()
            },
            b"",
        ),
        (
            kind::CANCEL,
            Header {
                call_id: 1,
                ..Header::default()
            },
            b"",
        ),
        (
            kind::ITEM,
            Header {
                call_id: 2,
                ..Header::default()
            },
            b"i",
        ),
        (
            kind::END,
            Header {
                call_id: 2,
                ..Header::default()
            },
            b"",
        ),
        (
            kind::RITEM,
            Header {
                call_id: 2,
                ..Header::default()
            },
            b"r",
        ),
        (
            kind::GRANT,
            Header {
                call_id: 2,
                limit: 7,
                ..Header::default()
            },
            b"",
        ),
        (
            kind::RGRANT,
            Header {
                call_id: 2,
                limit: 7,
                ..Header::default()
            },
            b"",
        ),
    ];
    for (k, h, payload) in cases {
        let mut b = Vec::new();
        append_header(&mut b, k, &h);
        let hdr_len = b.len();
        b.extend_from_slice(payload);
        assert_eq!(parse_header(k, &b), Some((h, payload)), "kind {k}");
        // a header cut one byte short is an error, except a PUBLISH, whose payload may be empty
        if k != kind::PUBLISH || hdr_len > 1 {
            assert_eq!(parse_header(k, &b[..hdr_len - 1]), None, "cut kind {k}");
        }
    }
    assert_eq!(parse_header(kind::PUBLISH, &[0x00]), None); // id 0
    assert_eq!(parse_header(kind::PUBLISH, &[0xFF, 0x7F + 1]), None); // id above 16383
    assert_eq!(parse_header(kind::REPLY, &[0, 0, 4]), None); // call id 0
    assert_eq!(parse_header(kind::CANCEL, &[1, 0, 9]), None); // a payload byte after CANCEL
    assert_eq!(parse_header(kind::REQUEST, &[32, 1, 0, 0]), None); // deadline 0
    assert_eq!(parse_header(9, &[1, 2, 3]), None); // a kind with no header
}
