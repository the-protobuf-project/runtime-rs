//! How a run ends without an update.

use std::sync::Arc;
use std::time::Duration;

use link::memory::{Wire, WireOptions};
use link::program;
use updates::{Error, Outcome, Reason, RunOptions, State, Version};

use super::rig::{NEXT, Rig, config, fast, release};

#[tokio::test]
async fn a_run_ends_when_the_device_refuses_or_stalls() {
    let (rel, _) = release(1000, NEXT);
    let r = Rig::new(|m| m.running = Version::new(9, 0, 0, 0));
    let a = r.run(&rel, 7, &fast(), Outcome::Refused).await;
    assert_eq!((a.outcome_reason, a.bytes_sent), (Reason::DOWNGRADE, 0));
    let r = Rig::new(|m| m.key = [0; 32]);
    let a = r.run(&rel, 7, &fast(), Outcome::Refused).await;
    assert_eq!(a.outcome_reason, Reason::BAD_SIGNATURE);
    let r = Rig::new(|m| m.deaf = true);
    let a = r.run(&rel, 7, &fast(), Outcome::Stalled).await;
    assert_eq!(a.segments, 3);
}

#[tokio::test]
async fn another_attempt_is_left_alone_and_can_be_cancelled() {
    let r = Rig::new(|_| {});
    let (rel, _) = release(1000, NEXT);
    let ready = RunOptions {
        no_apply: true,
        ..fast()
    };
    r.run(&rel, 7, &ready, Outcome::Ready).await;
    let a = r.run(&rel, 8, &fast(), Outcome::Foreign).await;
    assert_eq!(a.foreign, 7);
    assert_eq!(r.host.cancel(7).await, Ok(State::FAILED));
    r.run(&rel, 7, &fast(), Outcome::Cancelled).await;
    let past = r.host.history(8).await.unwrap();
    assert_eq!(past.len(), 1);
    assert_eq!((past[0].id, past[0].reason), (7, Reason::CANCELLED));
}

#[tokio::test]
async fn an_id_is_for_one_release() {
    let r = Rig::new(|_| {});
    let (rel, _) = release(1000, NEXT);
    r.run(&rel, 7, &fast(), Outcome::Confirmed).await;
    let (other, _) = release(500, Version::new(2, 0, 0, 0));
    r.run(&other, 8, &fast(), Outcome::Confirmed).await;
    let e = r.host.run(&other, 7, &fast()).await;
    assert!(matches!(e, Err(Error::OtherManifest(7))), "{e:?}");
    let e = r.host.run(&other, 0, &fast()).await;
    assert!(matches!(e, Err(Error::InvalidArgument(_))), "{e:?}");
}

#[tokio::test]
async fn a_device_out_of_reach_or_without_updates_ends_a_run() {
    let r = Rig::new(|_| {});
    let (rel, _) = release(1000, NEXT);
    r.wire.cut();
    let short = RunOptions {
        connect: Duration::from_millis(50),
        ..fast()
    };
    r.run(&rel, 7, &short, Outcome::Unreachable).await;

    let wire = Arc::new(Wire::new(WireOptions::default()));
    let _other = program::connect(wire.b(), config()).unwrap();
    let host = updates::connect(wire.a(), config()).unwrap();
    let a = host.run(&rel, 7, &fast()).await.unwrap();
    assert_eq!(a.outcome, Some(Outcome::Unsupported));
    host.close().await.unwrap();
}
