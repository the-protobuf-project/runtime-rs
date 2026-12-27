//! The entry points of the core on their own: refused settings, misuse, time, counters.

mod common;

use common::rig::{Pair, Rec, datagram};
use link::core::{Config, ConfigError, Core, Counter, Facts, State};
use link::error::Error;

fn new(cfg: Config, facts: Facts) -> Result<Core<Rec>, ConfigError> {
    Core::new(cfg, facts, Rec::default())
}

#[test]
fn a_closed_link_has_no_deadline_and_a_hello_is_18_bytes() {
    let mut c = new(Config::default(), datagram()).unwrap();
    assert_eq!((c.state(), c.next_deadline()), (State::Closed, None));
    assert_eq!(c.transport_up(0, 0), Err(Error::InvalidArgument));
    c.transport_up(0x1111, 0).unwrap();
    let mut buf = vec![0; c.wire_unit_size()];
    assert_eq!(c.poll_send(&mut buf, 0), Ok(Some(18)));
    assert_eq!(c.next_deadline(), Some(500));
    assert_eq!(c.counter(Counter::PacketsOut), 1);
    assert_eq!(c.poll_send(&mut buf[..5], 0), Err(Error::BufferTooSmall));
    assert_eq!(c.latest_nonce(), 0x1111);
}

#[test]
fn a_time_that_goes_back_is_taken_as_the_latest() {
    let mut c = new(Config::default(), datagram()).unwrap();
    c.transport_up(1, 1000).unwrap();
    let mut buf = vec![0; c.wire_unit_size()];
    c.poll_send(&mut buf, 1000).unwrap();
    assert_eq!(c.next_deadline(), Some(1500));
    c.tick(10).unwrap();
    assert_eq!(c.poll_send(&mut buf, 5).unwrap(), None);
    assert_eq!(c.next_deadline(), Some(1500));
}

#[test]
fn set_mtu_refuses_a_unit_that_is_too_small_and_loses_a_session_below_the_kept_size() {
    let cfg = Config {
        max_packet: 100,
        max_message: 2000,
        names_count: 4,
        ..Config::default()
    };
    let mut p = Pair::new(cfg, datagram());
    p.open();
    assert_eq!(p.a.set_mtu(10, p.now), Err(Error::InvalidArgument));
    p.a.publish(1, 32, true, &[7; 500], p.now).unwrap();
    let mut buf = vec![0; 200];
    assert!(p.a.poll_send(&mut buf, p.now).unwrap().is_some());
    p.a.set_mtu(30, p.now).unwrap();
    assert_eq!(p.a.state(), State::Hello);
    let last = p.a.listener_ref().events.last().copied().unwrap();
    assert_eq!(
        (last.1, last.0.name()),
        (link::core::LostCause::Mtu as i32, "SESSION_LOST")
    );
}

#[test]
fn close_takes_a_reason_of_one_byte() {
    let mut c = new(Config::default(), datagram()).unwrap();
    assert_eq!(c.close(256, 0), Err(Error::InvalidArgument));
    assert_eq!(c.close(255, 0), Ok(()));
    assert_eq!(c.state(), State::Closed);
}

#[test]
fn a_call_before_open_is_not_open_and_a_bad_channel_is_invalid() {
    let mut c = new(Config::default(), datagram()).unwrap();
    assert_eq!(c.call(1, 32, 100, b"", 0), Err(Error::NotOpen));
    assert_eq!(c.call(0, 32, 100, b"", 0), Err(Error::InvalidArgument));
    assert_eq!(c.call(1, 32, 0, b"", 0), Err(Error::InvalidArgument));
    assert_eq!(c.publish(9, 32, false, b"", 0), Err(Error::InvalidArgument));
    assert_eq!(c.ping(0), Err(Error::NotOpen));
    assert_eq!(c.cancel(5, 0), Err(Error::NotFound));
}

#[test]
fn garbage_in_every_state_is_counted_and_never_panics() {
    let mut r = common::Rng(0x5EED);
    for facts in [datagram(), common::rig::stream()] {
        let mut c = new(
            Config {
                max_packet: 60,
                names_count: 8,
                ..Config::default()
            },
            facts,
        )
        .unwrap();
        let mut buf = vec![0; c.wire_unit_size()];
        for step in 0..3000u64 {
            let n = r.below(90);
            c.receive(&r.bytes(n, 6), step * 7).unwrap();
            if step % 50 == 0 {
                c.transport_up(step as u32 + 1, step * 7).unwrap();
            }
            while c.poll_send(&mut buf, step * 7).unwrap().is_some() {}
        }
        assert!(c.counter(Counter::PacketsIn) > 0);
    }
}
