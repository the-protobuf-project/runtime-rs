//! The memory wire: fates, replay, cuts, closes and sizes.
#![cfg(feature = "memory")]

use link::memory::{CUT, Impairment, PEER_CLOSED, Stats, Wire, WireOptions};
use link::transport::{Bits, Event, Facts, Transport, TransportError, check};

fn wire(imp: Impairment) -> Wire {
    Wire::new(WireOptions {
        impairment: imp,
        manual_time: true,
        ..WireOptions::default()
    })
}

fn unit(i: usize) -> Vec<u8> {
    vec![(i >> 8) as u8, i as u8, 0xAA, 0x55, 7, 8, 9, 10]
}

fn drain(e: &mut link::memory::End) -> Vec<Vec<u8>> {
    std::iter::from_fn(|| e.try_recv())
        .filter_map(|ev| {
            if let Event::Received(d) = ev {
                Some(d)
            } else {
                None
            }
        })
        .collect()
}

/// Sends `n` units from A, lets a second go by, and returns what B got.
async fn run(imp: Impairment, n: usize) -> (Vec<Vec<u8>>, Stats) {
    let w = wire(imp);
    let (mut a, mut b) = (w.a(), w.b());
    assert!(matches!(b.try_recv(), Some(Event::Up { .. })));
    for i in 0..n {
        a.send(&unit(i)).await.unwrap();
    }
    w.advance(1000);
    (drain(&mut b), w.stats().0)
}

#[tokio::test]
async fn the_same_seed_gives_the_same_deliveries() {
    let ((a, sa), (b, sb), (c, _)) = (
        run(Impairment::harsh(7), 400).await,
        run(Impairment::harsh(7), 400).await,
        run(Impairment::harsh(8), 400).await,
    );
    assert!(a == b && sa == sb, "two runs of seed 7 differ");
    assert_ne!(a, c, "seeds 7 and 8 gave the same deliveries");
    assert!(
        sa.dropped > 0 && sa.repeated > 0 && sa.reordered > 0 && sa.delayed > 0 && sa.corrupted > 0,
        "{sa:?}"
    );
    let want = sa.input - sa.dropped + sa.repeated;
    assert_eq!((a.len() as u64, sa.output), (want, want), "{sa:?}");
}

#[tokio::test]
async fn a_mild_wire_delivers_most_units() {
    let (got, st) = run(Impairment::mild(1), 2000).await;
    assert!(
        st.dropped > 0 && st.dropped <= 60 && got.len() >= 1900,
        "{st:?}, delivered {}",
        got.len()
    );
}

#[tokio::test]
async fn dropping_everything_delivers_nothing() {
    let (got, st) = run(
        Impairment {
            drop: 1.0,
            seed: 3,
            ..Impairment::default()
        },
        50,
    )
    .await;
    assert!(got.is_empty());
    assert_eq!((st.input, st.dropped, st.output), (50, 50, 0));
}

#[tokio::test]
async fn an_impairment_lowers_the_facts_it_breaks() {
    let f = |imp| wire(imp).facts();
    assert_eq!(Bits::of(&f(Impairment::default())), Bits(15));
    let drop = f(Impairment {
        drop: 0.1,
        ..Impairment::default()
    });
    assert!(!drop.reliable && drop.integrity && drop.ordered);
    let corrupt = f(Impairment {
        corrupt: 0.1,
        ..Impairment::default()
    });
    assert!(!corrupt.integrity && corrupt.reliable);
    let reorder = f(Impairment {
        reorder: 0.1,
        ..Impairment::default()
    });
    assert!(!reorder.ordered && reorder.reliable);
    assert_eq!(f(Impairment::default()).mtu, 244);
}

#[tokio::test]
async fn a_delayed_unit_waits_for_the_clock() {
    let imp = Impairment {
        delay: 1.0,
        delay_min: std::time::Duration::from_millis(40),
        delay_max: std::time::Duration::from_millis(40),
        ..Impairment::default()
    };
    let w = wire(imp);
    let (mut a, mut b) = (w.a(), w.b());
    b.try_recv();
    a.send(&[1, 2, 3]).await.unwrap();
    assert!(drain(&mut b).is_empty());
    w.advance(39);
    assert!(drain(&mut b).is_empty());
    w.advance(1);
    assert_eq!(drain(&mut b), [vec![1, 2, 3]]);
}

#[tokio::test]
async fn a_cut_takes_both_ends_down_and_a_restore_up() {
    let w = wire(Impairment::default());
    let (mut a, mut b) = (w.a(), w.b());
    a.try_recv();
    b.try_recv();
    a.send(&[1]).await.unwrap();
    w.cut();
    assert_eq!(b.try_recv(), Some(Event::Received(vec![1])));
    assert_eq!(b.try_recv(), Some(Event::Down(Some(CUT.into()))));
    assert_eq!(a.try_recv(), Some(Event::Down(Some(CUT.into()))));
    a.send(&[2]).await.unwrap();
    assert_eq!(w.stats().0.dropped, 1);
    w.restore();
    assert_eq!(a.try_recv(), Some(Event::Up { size: 244 }));
    assert_eq!(b.try_recv(), Some(Event::Up { size: 244 }));
    a.send(&[3]).await.unwrap();
    assert_eq!(drain(&mut b), [vec![3]]);
}

#[tokio::test]
async fn a_close_takes_the_peer_down_and_ends_the_stream() {
    let w = wire(Impairment::default());
    let (mut a, mut b) = (w.a(), w.b());
    a.try_recv();
    b.try_recv();
    a.close().await.unwrap();
    a.close().await.unwrap();
    assert_eq!(a.recv().await, None);
    assert_eq!(a.send(&[1]).await, Err(TransportError::Closed));
    assert_eq!(b.recv().await, Some(Event::Down(Some(PEER_CLOSED.into()))));
    w.restore();
    assert_eq!(b.try_recv(), None, "a closed wire does not come back");
}

#[tokio::test]
async fn a_unit_above_the_unit_size_is_refused_and_a_new_size_is_an_event() {
    let w = wire(Impairment::default());
    let (mut a, mut b) = (w.a(), w.b());
    a.try_recv();
    b.try_recv();
    assert_eq!(a.send(&[0; 245]).await, Err(TransportError::UnitTooLarge));
    w.set_unit_size(100);
    assert_eq!(b.try_recv(), Some(Event::UnitSize(100)));
    assert_eq!(a.facts().mtu, 100);
    assert_eq!(a.send(&[0; 101]).await, Err(TransportError::UnitTooLarge));
}

#[tokio::test]
async fn recv_waits_for_a_unit_of_the_real_clock() {
    let w = Wire::new(WireOptions::default());
    let (mut a, mut b) = (w.a(), w.b());
    assert!(matches!(b.recv().await, Some(Event::Up { .. })));
    let reader = tokio::spawn(async move { b.recv().await });
    tokio::task::yield_now().await;
    a.send(&[9]).await.unwrap();
    assert_eq!(reader.await.unwrap(), Some(Event::Received(vec![9])));
}

#[test]
fn a_required_fact_that_the_transport_lacks_is_refused_by_name() {
    let f = Facts {
        mtu: 100,
        boundaries: true,
        integrity: true,
        ordered: true,
        reliable: false,
    };
    assert_eq!(check(&f, Bits::ORDERED), Ok(()));
    assert_eq!(check(&f, Bits::BOUNDARIES | Bits::INTEGRITY), Ok(()));
    let e = check(&f, Bits::ORDERED | Bits::RELIABLE).unwrap_err();
    assert_eq!(e.to_string(), "link: transport lacks reliable");
    assert_eq!(Bits(0).to_string(), "none");
    assert_eq!(
        (Bits::ORDERED | Bits::RELIABLE).to_string(),
        "ordered|reliable"
    );
}
