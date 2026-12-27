//! Packets: round trips and the refusals of HELLO.

use link::wire::{
    Ack, Data, DropReason, Hello, Packet, append_ack, append_data, append_hello, parse,
};

fn hello() -> Hello {
    Hello {
        echo: true,
        versions: 0x11,
        my_nonce: 0x1122_3344,
        echo_nonce: 5,
        max_packet: 244,
        max_message: 1024,
        frag_window: 8,
        capabilities: 0x41,
        names_count: 3,
    }
}

fn drop_of(b: &[u8]) -> DropReason {
    parse(b).unwrap_err()
}

#[test]
fn hello_round_trip_and_bytes() {
    let mut b = Vec::new();
    append_hello(&mut b, &hello());
    assert_eq!(b.len(), 18);
    assert_eq!(&b[..6], [0x01, 0x11, 0x44, 0x33, 0x22, 0x11]);
    assert_eq!(parse(&b), Ok(Packet::Hello(hello())));
}

#[test]
fn hello_refusals_are_bad_hello() {
    let cases: [fn(&mut Hello); 7] = [
        |h| h.versions = 0x12,
        |h| h.versions = 0x10,
        |h| h.my_nonce = 0,
        |h| h.max_packet = 19,
        |h| h.max_message = 0,
        |h| h.frag_window = 0,
        |h| h.names_count = 12257,
    ];
    for (i, f) in cases.iter().enumerate() {
        let mut h = hello();
        f(&mut h);
        let mut b = Vec::new();
        append_hello(&mut b, &h);
        assert_eq!(drop_of(&b), DropReason::BadHello, "{i}");
    }
    let mut b = Vec::new();
    append_hello(&mut b, &hello());
    assert_eq!(drop_of(&b[..17]), DropReason::Truncated);
}

#[test]
fn data_round_trip() {
    let cases = [
        Data {
            channel: 1,
            kind: 0,
            seq: 9,
            body: b"abc",
            ..Data::default()
        },
        Data {
            ack_req: true,
            channel: 15,
            kind: 8,
            seq: 255,
            body: b"",
            ..Data::default()
        },
        Data {
            frag: true,
            ack_req: true,
            channel: 2,
            kind: 1,
            seq: 3,
            total_len: 1000,
            body: b"xy",
            ..Data::default()
        },
        Data {
            frag: true,
            channel: 2,
            kind: 1,
            seq: 3,
            offset: 200,
            body: b"z",
            ..Data::default()
        },
    ];
    for d in cases {
        let mut b = Vec::new();
        append_data(&mut b, &d);
        assert_eq!(parse(&b), Ok(Packet::Data(d)), "{d:?}");
    }
}

#[test]
fn ack_round_trip() {
    for a in [
        Ack {
            channel: 3,
            status: 5,
            seq: 7,
            ..Ack::default()
        },
        Ack {
            progress: true,
            channel: 3,
            seq: 7,
            offset: 14,
            ..Ack::default()
        },
        Ack {
            progress: true,
            channel: 0,
            seq: 0,
            offset: 65534,
            status: 0,
        },
    ] {
        let mut b = Vec::new();
        append_ack(&mut b, &a);
        assert_eq!(parse(&b), Ok(Packet::Ack(a)));
    }
}
