//! The refused settings, the local results and the counters: their numbers and names.

mod common;

use common::rig::datagram;
use link::core::{COUNTER_NAMES, Config, ConfigError, Core, Counter, Counters, Facts};
use link::error::Error;
use link::wire::DropReason;

fn new(cfg: Config, facts: Facts) -> Result<Core<common::rig::Rec>, ConfigError> {
    Core::new(cfg, facts, common::rig::Rec::default())
}

#[test]
fn new_refuses_the_settings_the_c_init_refuses() {
    type Mutate = fn(&mut Config, &mut Facts);
    let bad: [(&str, Mutate); 10] = [
        ("max_packet 19", |c, _| c.max_packet = 19),
        ("max_message 70000", |c, _| c.max_message = 70_000),
        ("channels 17", |c, _| c.channels = 17),
        ("tx_slots 256", |c, _| c.tx_slots = 256),
        ("retries 256", |c, _| c.retries = 256),
        ("one digest for 2 names", |c, _| {
            c.names_count = 2;
            c.names_digests = vec![0];
        }),
        ("no codec", |c, _| c.codecs.clear()),
        ("stream_window 16", |c, _| c.stream_window = 16),
        ("mtu 19", |_, f| f.mtu = 19),
        ("mtu 23 with the trailer", |_, f| {
            f.integrity = false;
            f.mtu = 23;
        }),
    ];
    for (what, m) in bad {
        let (mut c, mut f) = (Config::default(), datagram());
        m(&mut c, &mut f);
        assert!(new(c, f).is_err(), "{what}");
    }
    let e = new(
        Config {
            channels: 17,
            ..Config::default()
        },
        datagram(),
    )
    .err()
    .unwrap();
    assert_eq!(
        e.to_string(),
        "link: invalid argument: channels is not 1..16"
    );
    assert!(new(Config::default(), datagram()).is_ok());
}

#[test]
fn the_local_results_have_the_numbers_of_the_c_contract() {
    let all = [
        (Error::WouldBlock, -1, "WOULD_BLOCK", "link: would block"),
        (
            Error::InvalidArgument,
            -2,
            "INVALID_ARGUMENT",
            "link: invalid argument",
        ),
        (
            Error::BufferTooSmall,
            -3,
            "BUFFER_TOO_SMALL",
            "link: buffer too small",
        ),
        (Error::BadState, -5, "BAD_STATE", "link: bad state"),
        (Error::NotOpen, -6, "NOT_OPEN", "link: not open"),
        (Error::UnknownId, -7, "UNKNOWN_ID", "link: unknown id"),
        (Error::TooLarge, -8, "TOO_LARGE", "link: too large"),
        (Error::NoCodec, -9, "NO_CODEC", "link: no codec"),
        (Error::NotFound, -10, "NOT_FOUND", "link: not found"),
        (Error::Busy, -11, "BUSY", "link: busy"),
        (Error::NoHandler, -12, "NO_HANDLER", "link: no handler"),
        (Error::Unsupported, -13, "UNSUPPORTED", "link: unsupported"),
    ];
    for (e, code, name, text) in all {
        assert_eq!(
            (e.code(), e.name(), e.to_string().as_str()),
            (code, name, text)
        );
    }
}

#[test]
fn every_drop_reason_has_its_counter_and_every_counter_its_name() {
    for (i, name) in COUNTER_NAMES.iter().enumerate() {
        let c = Counter::ALL[i];
        assert_eq!((c.name(), Counter::from_name(name)), (*name, Some(c)));
    }
    assert_eq!(Counter::from_name("PLAIN"), None);
    use DropReason as D;
    let drops = [
        D::BadFormat,
        D::BadType,
        D::ReservedFlag,
        D::Truncated,
        D::BadVarint,
        D::BadFragment,
        D::BadHello,
        D::Crc,
        D::Cobs,
        D::FrameTooLong,
        D::EmptyFrame,
        D::Oversize,
        D::NotEstablished,
        D::StaleSeq,
        D::Gap,
        D::NoSlot,
        D::NoChannel,
        D::UnsolicitedAck,
        D::BadAck,
        D::Protocol,
    ];
    assert_eq!(drops.len(), D::COUNT);
    for d in drops {
        assert_eq!(Counter::from_drop(d).name(), d.name());
        assert_eq!(Counter::from_drop(d) as usize, d.index());
    }
    let mut z = Counters::default();
    assert_eq!(z.get(Counter::Crc), 0);
    z.0[Counter::Crc as usize] = 3;
    assert_eq!(z.get(Counter::Crc), 3);
}
