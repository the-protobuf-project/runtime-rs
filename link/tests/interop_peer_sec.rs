//! The protected peer `linkpeer --key` (docs/interop.md section 10): the options and the exit code
//! 2, two protected peers that open and carry a publish and a call, a wrong key that never opens
//! and one side off. The design under test needs an independent review (spec section 10).

mod common;

use std::process::{Command, Stdio};

use common::peer::{PEER, Proc, peer};

/// The test key of the C tests (docs/interop.md 10.1); it protects nothing.
const KEY: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";
const INIT: &str = "init A 244 1 4 200 2 3 4 64 17 4";

#[test]
fn a_bad_command_line_exits_with_2_before_the_banner() {
    let long = format!("{KEY}00");
    let not_hex = KEY.replace('0', "g");
    let cases: Vec<Vec<&str>> = vec![
        vec!["--key"],
        vec!["--key", "00"],
        vec!["--key", &long],
        vec!["--key", &not_hex],
        vec!["--key", KEY, "--key-id", "256"],
        vec!["--key", KEY, "--key-id", "-1"],
        vec!["--key", KEY, "--key-id", "0x1"],
        vec!["--key-id"],
        vec!["--wrong-key"],
        vec!["--udp", "4000", "4001", "--key", KEY],
        vec!["--udp", "4000", "4001", "--wrong-key"],
        vec!["--fault", "1"],
        vec!["bogus"],
    ];
    for args in cases {
        let out = Command::new(PEER)
            .args(&args)
            .stdin(Stdio::null())
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(2), "{args:?}");
        assert!(out.stdout.is_empty(), "no banner: {args:?}");
        assert_eq!(
            String::from_utf8_lossy(&out.stderr).lines().count(),
            1,
            "{args:?}"
        );
    }
}

#[test]
fn the_options_come_in_any_order_and_the_key_id_alone_does_nothing() {
    for args in [
        vec!["--key-id", "7", "--key", KEY],
        vec!["--wrong-key", "--key", KEY, "--key-id", "255"],
        vec!["--key-id", "7"],
        vec!["--key", KEY, "--key", KEY, "--key-id", "1", "--key-id", "2"],
    ] {
        let mut p = peer(&args);
        assert_eq!(p.ask("quit"), ["rc 0", "ok"], "{args:?}");
    }
}

/// The lines of an answer that the tests look at.
fn seen(r: &[String]) -> impl Iterator<Item = String> + '_ {
    r.iter()
        .filter(|l| l.starts_with("event ") || l.starts_with("message "))
        .cloned()
}

/// Polls `from` until none and gives each unit to `to`; true when a unit moved.
fn drain(
    from: &mut Proc,
    to: &mut Proc,
    t: u64,
    said: &mut Vec<String>,
    heard: &mut Vec<String>,
) -> bool {
    let mut moved = false;
    loop {
        let r = from.ask(&format!("poll {t}"));
        said.extend(seen(&r));
        let Some(u) = r[0].strip_prefix("unit ") else {
            return moved;
        };
        heard.extend(seen(&to.ask(&format!("rx {t} {u}"))));
        moved = true;
    }
}

/// Carries the units of both peers to each other until nothing moves; the lines of each.
fn carry(a: &mut Proc, b: &mut Proc, t: u64) -> (Vec<String>, Vec<String>) {
    let (mut la, mut lb) = (Vec::new(), Vec::new());
    loop {
        let x = drain(a, b, t, &mut la, &mut lb);
        let y = drain(b, a, t, &mut lb, &mut la);
        if !x && !y {
            return (la, lb);
        }
    }
}

fn start(a: &[&str], b: &[&str]) -> (Proc, Proc) {
    let (mut a, mut b) = (peer(a), peer(b));
    a.ask(INIT);
    b.ask(&INIT.replace("init A", "init B"));
    (a, b)
}

/// Whether a line of `v` starts with `p`.
fn any(v: &[String], p: &str) -> bool {
    v.iter().any(|l| l.starts_with(p))
}

#[test]
fn two_protected_peers_open_and_carry_an_acknowledged_publish() {
    let k = ["--key", KEY, "--key-id", "7"];
    let (mut a, mut b) = start(&k, &k);
    let t = 1000;
    a.ask(&format!("up {t}"));
    b.ask(&format!("up {t}"));
    let (la, lb) = carry(&mut a, &mut b, t);
    assert!(
        any(&la, "event OPEN") && any(&lb, "event OPEN"),
        "{la:?} {lb:?}"
    );
    for l in [&la, &lb] {
        assert!(!any(l, "event SECURITY") && !any(l, "event LOST"), "{l:?}");
    }
    assert_eq!(
        a.ask(&format!("publish {t} 1 40 ack 7 0102")),
        ["rc 0", "ok"]
    );
    let (la, lb) = carry(&mut a, &mut b, t);
    assert_eq!(lb, ["message 1 40 1 0102"]);
    assert!(la.is_empty(), "{la:?}");
}

#[test]
fn a_wrong_key_never_opens_and_both_peers_print_the_auth_refusal() {
    let (mut a, mut b) = start(
        &["--key", KEY, "--key-id", "7"],
        &["--key", KEY, "--key-id", "7", "--wrong-key"],
    );
    a.ask("up 1000");
    b.ask("up 1000");
    let (la, lb) = carry(&mut a, &mut b, 1000);
    for l in [&la, &lb] {
        assert!(l.iter().any(|x| x == "event SECURITY_REFUSED 8"), "{l:?}");
        assert!(!any(l, "event OPEN") && !any(l, "message"), "{l:?}");
        assert!(
            l.iter()
                .filter(|x| x.contains("SECURITY_REFUSED"))
                .all(|x| x.ends_with(" 8"))
        );
    }
    assert_eq!(
        a.ask("publish 1000 1 40 ack 7 -"),
        ["rc -6", "ok"],
        "not open"
    );
    let c = a.ask("counters");
    assert_eq!(
        c[0].split(' ').nth(4),
        Some("0"),
        "no session opened: {c:?}"
    );
}

#[test]
fn one_side_off_is_told_once_and_the_plain_side_prints_nothing_secure() {
    for a_protected in [true, false] {
        let k: &[&str] = &["--key", KEY, "--key-id", "7"];
        let (mut a, mut b) = if a_protected {
            start(k, &[])
        } else {
            start(&[], k)
        };
        a.ask("up 1000");
        b.ask("up 1000");
        let (la, lb) = carry(&mut a, &mut b, 1000);
        let (prot, plain) = if a_protected { (la, lb) } else { (lb, la) };
        assert_eq!(
            prot.iter()
                .filter(|l| *l == "event SECURITY_DIFFERS 0")
                .count(),
            1,
            "{prot:?}"
        );
        assert!(
            prot.iter()
                .filter(|l| l.contains("SECURITY_REFUSED"))
                .all(|l| l.ends_with(" 4"))
        );
        assert!(
            !any(&plain, "event SECURITY") && !any(&plain, "event OPEN"),
            "{plain:?}"
        );
        assert!(!any(&prot, "event OPEN"), "{prot:?}");
    }
}
