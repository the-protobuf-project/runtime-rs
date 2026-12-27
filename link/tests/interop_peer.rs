//! The peer binary `linkpeer` (docs/interop.md): the grammar of the lockstep profile, and two
//! Rust peers joined by a tiny orchestrator.

mod common;

use common::peer::{PEER, Proc, peer_at};

fn peer(args: &[&str]) -> Proc {
    peer_at(PEER, args)
}

const INIT: &str = "init A 244 1 4 200 2 3 4 64 17 4";

#[test]
fn the_lockstep_grammar_answers_as_the_protocol_says() {
    let mut p = peer(&[]);
    assert!(p.ask("bogus")[0].starts_with("err unknown command"));
    assert!(p.ask("tick  5")[0].starts_with("err empty word"));
    assert_eq!(p.ask("tick 5"), ["err not initialised"]);
    assert!(
        p.ask("init A 244 0 4 200 2 3 4 64 17")[0].starts_with("err "),
        "flags need bit 0"
    );
    assert_eq!(
        p.ask("init A 244 1 4 200 2 3 4 64 17 99"),
        ["rc -2", "ok"],
        "a refused window"
    );
    assert_eq!(p.ask(INIT), ["rc 0", "ok"]);
    assert_eq!(p.ask("up 1000"), ["rc 0", "ok"]);
    let unit = p.ask("poll 1000");
    assert!(
        unit[0].starts_with("unit ") && unit[1..] == ["rc 0", "ok"],
        "{unit:?}"
    );
    assert_eq!(p.ask("poll 1000"), ["none", "rc 0", "ok"]);
    assert!(p.ask("deadline")[0].starts_with("deadline "));
    let c = p.ask("counters");
    assert_eq!(c[0].split(' ').count(), 11, "ten counters: {c:?}");
    assert_eq!(
        p.ask("publish 1000 1 40 ack 7 -"),
        ["rc -6", "ok"],
        "not open yet"
    );
    assert_eq!(p.ask("cancel 1000 9"), ["rc -10", "ok"], "no such tag");
    assert_eq!(p.ask("quit"), ["rc 0", "ok"]);
    assert!(p.child.wait().unwrap().success());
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
        said.extend(
            r.iter()
                .filter(|l| {
                    !l.starts_with("unit") && *l != "none" && !l.starts_with("rc") && *l != "ok"
                })
                .cloned(),
        );
        let Some(u) = r[0].strip_prefix("unit ") else {
            return moved;
        };
        heard.extend(
            to.ask(&format!("rx {t} {u}"))
                .into_iter()
                .filter(|l| !l.starts_with("rc") && l != "ok"),
        );
        moved = true;
    }
}

/// Carries the units of both peers to each other until nothing moves, and returns what each said.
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

/// A session, an acknowledged publish, a call and a stream between two peers of any program.
fn scenario(mut a: Proc, mut b: Proc) {
    a.ask(INIT);
    b.ask(&INIT.replace("init A", "init B"));
    let t = 1000;
    a.ask(&format!("up {t}"));
    b.ask(&format!("up {t}"));
    let (la, lb) = carry(&mut a, &mut b, t);
    assert!(
        la.iter().any(|l| l.starts_with("event OPEN"))
            && lb.iter().any(|l| l.starts_with("event OPEN")),
        "{la:?} {lb:?}"
    );
    // An acknowledged publish: the message at B, the end (status 0) at A.
    assert_eq!(
        a.ask(&format!("publish {t} 1 40 ack 7 0102")),
        ["rc 0", "ok"]
    );
    let (la, lb) = carry(&mut a, &mut b, t);
    assert_eq!(lb, ["message 1 40 1 0102"]);
    assert_eq!(la, ["done 7 0"]);
    // A call: the request at B, B replies, the result at A.
    assert_eq!(a.ask(&format!("call {t} 2 41 5000 8 aa")), ["rc 0", "ok"]);
    let (_, lb) = carry(&mut a, &mut b, t);
    let call: u32 = lb[0].split(' ').nth(1).unwrap().parse().unwrap();
    assert_eq!(lb[0], format!("request {call} 2 41 5000 aa"));
    assert_eq!(b.ask(&format!("reply {t} {call} 0 bb")), ["rc 0", "ok"]);
    let (la, _) = carry(&mut a, &mut b, t);
    assert_eq!(la, ["result 8 0 bb"]);
    // A stream: an item at the callee, consumed; an RITEM at the caller, consumed.
    assert_eq!(a.ask(&format!("call {t} 3 42 5000 9 -")), ["rc 0", "ok"]);
    let (_, lb) = carry(&mut a, &mut b, t);
    let call: u32 = lb[0].split(' ').nth(1).unwrap().parse().unwrap();
    assert_eq!(a.ask(&format!("item {t} 9 cc")), ["rc 0", "ok"]);
    assert_eq!(b.ask(&format!("ritem {t} {call} dd")), ["rc 0", "ok"]);
    let (la, lb) = carry(&mut a, &mut b, t);
    assert_eq!(
        (la, lb),
        (
            vec!["ritem 9 dd".to_string()],
            vec![format!("item {call} cc")]
        )
    );
    assert_eq!(
        b.ask(&format!("consume {t} callee {call} 1")),
        ["rc 0", "ok"]
    );
    assert_eq!(a.ask(&format!("consume {t} caller 9 1")), ["rc 0", "ok"]);
    assert_eq!(a.ask(&format!("end {t} 9")), ["rc 0", "ok"]);
    let (_, lb) = carry(&mut a, &mut b, t);
    assert_eq!(lb, [format!("event REQUEST_END {call}")]);
    assert_eq!(
        a.ask(&format!("item {t} 9 ee")),
        ["rc -2", "ok"],
        "an item after END"
    );
    assert_eq!(a.ask("quit"), ["rc 0", "ok"]);
    assert_eq!(b.ask("quit"), ["rc 0", "ok"]);
}

#[test]
fn two_rust_peers_open_a_session_and_run_a_publish_a_call_and_a_stream() {
    scenario(peer(&[]), peer(&[]));
}

/// With LINK_GO_PEER set to the Go peer binary (runtime-go, cmd/linkpeer), the same
/// exchange with the Rust peer on each side in turn.
#[test]
fn a_rust_peer_and_the_go_peer_agree_when_one_is_given() {
    let Ok(go) = std::env::var("LINK_GO_PEER") else {
        return;
    };
    scenario(peer(&[]), peer_at(&go, &[]));
    scenario(peer_at(&go, &[]), peer(&[]));
}
