//! protocol 6.5.5: the `state` frames of a channel.

use super::super::wsfix::hub;
use super::{CHAT, UPLOAD, WATCH, open, open_with, say, send, start};
use crate::gateway::tests::wsrig::Rig;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::time::timeout;

async fn with_states() -> Rig {
    let mut rig = start(&hub()).await;
    rig.states = true;
    rig
}

fn state(n: u32, name: &str) -> Value {
    json!({"channel": n, "state": name})
}

#[tokio::test]
async fn a_call_is_open_then_half_closed_then_has_its_status() {
    let mut rig = with_states().await;
    open(&mut rig, 1, CHAT).await;
    assert_eq!(rig.json().await, state(1, "open"));
    say(&mut rig, 1, "one").await;
    say(&mut rig, 1, "two").await;
    send(&mut rig, 1, "end", "{}").await;
    // Every message before the end was taken, and answered, before it is said.
    assert!(rig.json().await.get("message").is_some());
    assert!(rig.json().await.get("message").is_some());
    assert_eq!(rig.json().await, state(1, "half_closed"));
    assert_eq!(rig.json().await["status"]["name"], "OK");
}

#[tokio::test(start_paused = true)]
async fn a_state_needs_no_credit() {
    let mut rig = with_states().await;
    open_with(&mut rig, 1, &format!(r#"{{"path":"{UPLOAD}","credit":0}}"#)).await;
    assert_eq!(rig.json().await, state(1, "open"));
    send(&mut rig, 1, "end", "{}").await;
    assert_eq!(rig.json().await, state(1, "half_closed"));
    // The response does.
    let more = timeout(Duration::from_millis(100), rig.try_frame()).await;
    assert!(more.is_err(), "{more:?}");
}

#[tokio::test]
async fn a_server_stream_is_only_open_and_a_refused_open_has_no_state() {
    let mut rig = with_states().await;
    open(&mut rig, 1, &format!("{WATCH}?n=1")).await;
    assert_eq!(rig.json().await, state(1, "open"));
    assert!(rig.json().await.get("message").is_some());
    assert_eq!(rig.json().await["status"]["name"], "OK");
    open(&mut rig, 2, "/nowhere").await;
    assert_eq!(rig.json().await["status"]["name"], "NOT_FOUND");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_state_follows_the_status() {
    let mut rig = with_states().await;
    for n in 1..=200 {
        open(&mut rig, n, CHAT).await;
        send(&mut rig, n, "end", "{}").await;
        send(&mut rig, n, "cancel", "{}").await;
        loop {
            let frame = rig.json().await;
            assert_eq!(frame["channel"], n, "after its status: {frame}");
            if frame.get("status").is_some() {
                break;
            }
        }
    }
}
