//! The peer binary `linkpeer` in the real-time profile: two peers over loopback UDP, and the
//! command lines it refuses.

mod common;

use std::process::Command;
use std::time::Duration;

use common::peer::{PEER, peer};

fn free_port() -> u16 {
    std::net::UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

#[test]
fn two_real_time_peers_talk_over_loopback_udp() {
    let (pa, pb) = (free_port(), free_port());
    let mut a = peer(&["--udp", &pa.to_string(), &pb.to_string()]);
    let mut b = peer(&["--udp", &pb.to_string(), &pa.to_string()]);
    a.send("init A 244 1 4 200 2 3 4 64 17");
    b.send("init B 244 1 4 200 2 3 4 64 17");
    let within = Duration::from_secs(10);
    a.wait(within, |l| l.starts_with("event OPEN"));
    b.wait(within, |l| l.starts_with("event OPEN"));
    a.send("publish 0 1 40 ack 7 0102");
    b.wait(within, |l| l == "message 1 40 1 0102");
    a.wait(within, |l| l == "done 7 0");
    a.send("publish 0 1 40 be 8 03");
    a.wait(within, |l| l == "sent 8");
    a.send("call 0 2 41 5000 9 aa");
    let req = b.wait(within, |l| l.starts_with("request "));
    let call = req.split(' ').nth(1).unwrap().to_string();
    b.send(&format!("reply 0 {call} 0 bb"));
    a.wait(within, |l| l == "result 9 0 bb");
    a.send("bogus");
    a.wait(within, |l| l.starts_with("err "));
    for p in [&mut a, &mut b] {
        p.send("quit");
        p.wait(within, |l| l == "bye");
        assert!(p.child.wait().unwrap().success());
    }
}

#[test]
fn a_bad_command_line_exits_with_2_and_no_banner() {
    for args in [
        &["--udp", "1", "2", "--bad", "mild"][..],
        &["--udp", "0", "2"],
        &["--bad"],
        &["x"],
    ] {
        let o = Command::new(PEER).args(args).output().unwrap();
        assert_eq!(o.status.code(), Some(2), "{args:?}");
        assert!(o.stdout.is_empty(), "{args:?}");
    }
}
