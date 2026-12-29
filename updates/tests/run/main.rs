//! Whole updates against a device in memory.

mod device;
mod ends;
mod finish;
mod rig;
mod serve;

use std::time::Duration;

use link::memory::Impairment;
use rig::{NEXT, Rig, fast, release};
use updates::{Outcome, Reason, RunOptions, State, Trial, Version};

#[tokio::test]
async fn an_update_is_sent_tried_and_confirmed() {
    let r = Rig::new(|_| {});
    let (rel, image) = release(5000, NEXT);
    let a = r.run(&rel, 7, &fast(), Outcome::Confirmed).await;
    assert_eq!(r.dev.latest().slot, image);
    assert_eq!((a.bytes_sent, a.resent, a.segments), (5000, 0, 1));
    assert_eq!((a.running, a.to), (NEXT, NEXT));
    assert_eq!(a.from, Version::new(1, 0, 0, 0));
    assert_eq!(r.dev.memory().starts, 2);
    let times = [
        a.planned,
        a.offered,
        a.first_byte,
        a.last_byte,
        a.applied,
        a.ended,
    ];
    assert!(times.iter().all(Option::is_some), "{a:?}");
    let seen = r.seen.lock().unwrap().clone();
    assert_eq!(seen.first(), Some(&State::OFFERED));
    assert!(seen.contains(&State::TRIAL), "{seen:?}");
    assert_eq!(seen.last(), Some(&State::CONFIRMED));
    let again = r.run(&rel, 7, &fast(), Outcome::Confirmed).await;
    assert_eq!((again.bytes_sent, r.dev.memory().starts), (0, 2));
}

#[tokio::test]
async fn the_old_image_comes_back() {
    let (rel, _) = release(300, NEXT);
    let revert = RunOptions {
        trial: Trial::Revert,
        ..fast()
    };
    let a = Rig::new(|_| {})
        .run(&rel, 7, &revert, Outcome::RolledBack)
        .await;
    assert_eq!(a.outcome_reason, Reason::HOST_ROLLBACK);
    let r = Rig::new(|m| m.drops_trial = true); // the image does not start
    let a = r.run(&rel, 7, &fast(), Outcome::RolledBack).await;
    assert_eq!(a.outcome_reason, Reason::TRIAL_RESET);
}

#[tokio::test]
async fn a_run_can_stop_before_the_end_and_go_on() {
    let r = Rig::new(|_| {});
    let (rel, _) = release(1000, NEXT);
    let ready = RunOptions {
        no_apply: true,
        ..fast()
    };
    r.run(&rel, 7, &ready, Outcome::Ready).await;
    let leave = RunOptions {
        trial: Trial::Leave,
        ..fast()
    };
    r.run(&rel, 7, &leave, Outcome::Trial).await;
    let a = r.run(&rel, 7, &fast(), Outcome::Confirmed).await;
    assert_eq!(a.bytes_sent, 0);
}

#[tokio::test]
async fn an_upload_goes_on_where_it_stopped() {
    let r = Rig::new(|_| {});
    let (rel, image) = release(60_000, NEXT);
    let o = fast();
    tokio::select! {
        a = r.host.run(&rel, 7, &o) => panic!("ended: {a:?}"),
        () = r.holds(10_000) => {}
    }
    let a = r.run(&rel, 7, &fast(), Outcome::Confirmed).await;
    assert!(a.bytes_sent < 50_000, "sent {}", a.bytes_sent);
    assert_eq!(r.dev.latest().slot, image);
}

#[tokio::test]
async fn cuts_do_not_end_an_update() {
    let r = Rig::new(|_| {});
    let (rel, image) = release(60_000, NEXT);
    let cuts = async {
        for at in [5000, 20_000, 40_000] {
            r.holds(at).await;
            r.wire.cut();
            tokio::time::sleep(Duration::from_millis(5)).await;
            r.wire.restore();
        }
    };
    let o = fast();
    let (a, ()) = tokio::join!(r.run(&rel, 7, &o, Outcome::Confirmed), cuts);
    assert!(a.segments >= 2, "{a:?}");
    assert_eq!(r.dev.latest().slot, image);
}

#[tokio::test]
async fn a_bad_link_does_not_end_an_update() {
    let r = Rig::over(Impairment::mild(3), |_| {});
    let (rel, image) = release(6000, NEXT);
    r.run(&rel, 7, &fast(), Outcome::Confirmed).await;
    assert_eq!(r.dev.latest().slot, image);
}

#[tokio::test]
async fn a_busy_device_is_asked_again() {
    // Three uploads that bring nothing would be a stall; a device that says "not now" is none.
    let r = Rig::new(|m| (m.busy_offers, m.busy_uploads) = (2, 5));
    let (rel, _) = release(1000, NEXT);
    let ready = RunOptions {
        no_apply: true,
        ..fast()
    };
    let a = r.run(&rel, 7, &ready, Outcome::Ready).await;
    assert_eq!((a.segments, a.error_count), (6, 0), "{a:?}");
}

#[tokio::test]
async fn a_device_that_forgot_the_attempt_is_not_updated_again() {
    let r = Rig::new(|_| {});
    let (rel, _) = release(60_000, NEXT);
    let forget = async {
        r.holds(5000).await;
        r.dev.memory().log.clear();
    };
    let o = fast();
    tokio::join!(r.run(&rel, 7, &o, Outcome::Lost), forget);
}
