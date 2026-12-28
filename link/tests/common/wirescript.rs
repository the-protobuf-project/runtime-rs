//! A fixed script over two cores that records every unit that crosses, as a digest: the same bytes
//! with the feature `trace` off, on with no mask, and on with every group (tracing-tests.md T1).

use link::core::{Config, Facts};

use super::rig::Pair;

/// What the script put on the wire: a hash of every unit in order, and how many there were.
pub type Digest = (u64, usize);

fn cfg() -> Config {
    Config {
        max_packet: 100,
        max_message: 2000,
        names_count: 16,
        stream_window: 4,
        ack_timeout_ms: 100,
        retries: 5,
        ..Config::default()
    }
}

fn facts() -> Facts {
    Facts {
        mtu: 100,
        boundaries: true,
        integrity: true,
        ordered: true,
        reliable: false,
    }
}

/// Moves units until both ends are quiet; `lose(from_a, nth)` drops a unit before it arrives.
fn pump(p: &mut Pair, sent: &mut [usize; 2], d: &mut Digest, lose: &dyn Fn(bool, usize) -> bool) {
    let mut buf = vec![0; 200];
    for _ in 0..10_000 {
        let mut moved = false;
        for from_a in [true, false] {
            let (src, dst) = if from_a {
                (&mut p.a, &mut p.b)
            } else {
                (&mut p.b, &mut p.a)
            };
            if let Some(n) = src.poll_send(&mut buf, p.now).unwrap() {
                for b in &buf[..n] {
                    d.0 = (d.0 ^ u64::from(*b)).wrapping_mul(0x0000_0100_0000_01b3);
                }
                d.1 += 1;
                let nth = sent[usize::from(!from_a)];
                sent[usize::from(!from_a)] += 1;
                if !lose(from_a, nth) {
                    dst.receive(&buf[..n], p.now).unwrap();
                }
                moved = true;
            }
        }
        if !moved {
            return;
        }
    }
    panic!("the cores never fall silent");
}

/// Runs the script. `prepare` sees both cores before the session opens, to set a hook's mask.
pub fn run(prepare: impl Fn(&mut Pair)) -> Digest {
    let mut p = Pair::new(cfg(), facts());
    prepare(&mut p);
    let (mut d, mut sent) = ((0xcbf2_9ce4_8422_2325, 0), [0, 0]);
    p.a.transport_up(0x11, 0).unwrap();
    p.b.transport_up(0x22, 0).unwrap();
    pump(&mut p, &mut sent, &mut d, &|_, _| false);
    p.b.listener().reply = Some((0, b"pong".to_vec()));
    // The units of the steps below: an acknowledged publish, a best-effort one, a call, and a call
    // whose first packet is lost, so that a timer sends it again.
    let steps: [&dyn Fn(&mut Pair); 4] = [
        &|p| p.a.publish(1, 40, true, b"abc", p.now).unwrap(),
        &|p| p.b.publish(1, 41, false, &[7; 150], p.now).unwrap(),
        &|p| {
            p.a.call(2, 33, 5000, b"ping", p.now).unwrap();
        },
        &|p| {
            p.a.call(2, 33, 5000, &[9; 220], p.now).unwrap();
        },
    ];
    for (i, step) in steps.iter().enumerate() {
        step(&mut p);
        let first = sent[0];
        let lose = move |from_a: bool, nth: usize| i == 3 && from_a && nth == first;
        pump(&mut p, &mut sent, &mut d, &lose);
        for _ in 0..8 {
            p.now += 50;
            p.a.tick(p.now).unwrap();
            p.b.tick(p.now).unwrap();
            pump(&mut p, &mut sent, &mut d, &lose);
        }
    }
    d
}
