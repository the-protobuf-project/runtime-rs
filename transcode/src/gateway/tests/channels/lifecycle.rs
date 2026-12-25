//! protocol 6.5.5: how a connection ends, and what it takes with it.

use super::super::websocket::{recording, with_options};
use super::super::wsfix::hub;
use super::super::wsrig::{PING, PONG, connect_with};
use super::calls::counting;
use super::{CHAT, WATCH, endpoint, open, open_with, say, send, start, status_of, until_status};
use crate::gateway::WebSocketOptions;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::time::{sleep, timeout};

/// Reads what the server has sent: pings only, or the test fails.
async fn only_pings(rig: &mut super::Rig) {
    while let Ok(Some(frame)) = timeout(Duration::from_millis(1), rig.try_frame()).await {
        assert_eq!(frame.op, PING, "{frame:?}");
    }
}

#[tokio::test]
async fn shutdown_gives_every_channel_unavailable_then_closes_with_1001() {
    let (gateway, recorder) = recording();
    let mut rig = start(&gateway).await;
    for n in 1..=3 {
        open(&mut rig, n, CHAT).await;
        say(&mut rig, n, "hi").await;
        rig.json().await;
    }
    gateway.shutdown();
    let seen = until_status(&mut rig, &[1, 2, 3]).await;
    for n in 1..=3 {
        let status = seen[&n].last().unwrap();
        assert_eq!(
            status["status"],
            serde_json::json!({"code": 14, "name": "UNAVAILABLE"})
        );
        assert_eq!(status["error"]["code"], 503);
        assert_eq!(super::reason(status), "SHUTTING_DOWN");
    }
    // No status closes the connection: it ends with 1001, once all have one.
    assert_eq!(rig.closed().await.0, 1001);
    rig.close(1001).await;
    gateway.websocket_closed().await;
    assert_eq!(recorder.0.lock().unwrap().completed, ["UNAVAILABLE"; 3]);
}

#[tokio::test]
async fn a_new_open_during_shutdown_is_refused_the_same_way() {
    let gateway = hub();
    let mut rig = start(&gateway).await;
    open(&mut rig, 1, CHAT).await;
    say(&mut rig, 1, "hi").await;
    rig.json().await;
    gateway.shutdown();
    open(&mut rig, 2, CHAT).await;
    // The refusal is there unless the connection was already over: both are right.
    loop {
        let frame = rig.json_or_close().await;
        let Some(frame) = frame else { break };
        if frame["channel"] == 2 {
            assert_eq!(frame["status"]["name"], "UNAVAILABLE");
            assert_eq!(super::reason(&frame), "SHUTTING_DOWN");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn with_no_channel_open_for_the_idle_timeout_the_close_is_1000() {
    let mut rig = start(&hub()).await;
    // The client is not silent: pongs keep it alive, but it has no call.
    for _ in 0..2 {
        sleep(Duration::from_secs(20)).await;
        rig.frame(PONG, true, b"", true).await;
    }
    sleep(Duration::from_secs(15)).await;
    only_pings(&mut rig).await;
    sleep(Duration::from_secs(10)).await;
    assert_eq!(rig.closed().await.0, 1000);
    rig.close(1000).await;
    assert!(rig.try_frame().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn a_silent_client_with_no_call_is_closed_with_1000_whichever_timer_is_first() {
    let mut rig = start(&hub()).await;
    assert_eq!(rig.closed().await.0, 1000);
}

#[tokio::test(start_paused = true)]
async fn an_open_channel_keeps_the_connection_and_its_end_starts_the_clock() {
    let mut rig = start(&hub()).await;
    open(&mut rig, 1, &format!("{WATCH}?n=0&hold")).await;
    for _ in 0..10 {
        sleep(Duration::from_secs(20)).await;
        rig.frame(PONG, true, b"", true).await;
        only_pings(&mut rig).await;
    }
    send(&mut rig, 1, "cancel", "{}").await;
    assert_eq!(status_of(&mut rig, 1).await["status"]["name"], "CANCELLED");
    for _ in 0..2 {
        sleep(Duration::from_secs(20)).await;
        rig.frame(PONG, true, b"", true).await;
    }
    sleep(Duration::from_secs(15)).await;
    only_pings(&mut rig).await;
    sleep(Duration::from_secs(10)).await;
    assert_eq!(rig.closed().await.0, 1000);
}

#[tokio::test(start_paused = true)]
async fn a_silent_client_with_calls_open_is_gone_with_1001_and_its_calls_cancelled() {
    let (gateway, recorder) = recording();
    let mut rig = start(&gateway).await;
    open(&mut rig, 1, &format!("{WATCH}?n=0&hold")).await;
    open(&mut rig, 2, CHAT).await;
    assert_eq!(rig.closed().await.0, 1001);
    rig.close(1001).await;
    assert!(
        rig.try_frame().await.is_none(),
        "no status after an idle close"
    );
    gateway.websocket_closed().await;
    assert_eq!(recorder.0.lock().unwrap().completed, ["CANCELLED"; 2]);
}

#[tokio::test]
async fn losing_the_connection_cancels_every_call_and_leaks_nothing() {
    let (gateway, counts) = counting(10);
    let mut rig = start(&gateway).await;
    for n in 1..=5 {
        open(&mut rig, n, &format!("{WATCH}?n=1&hold")).await;
        assert_eq!(rig.json().await["channel"], n);
    }
    assert_eq!(counts.running.load(Ordering::SeqCst), 5);
    drop(rig);
    timeout(Duration::from_secs(5), gateway.websocket_closed())
        .await
        .unwrap();
    assert_eq!(counts.running.load(Ordering::SeqCst), 0);
    assert_eq!(gateway.websocket_calls(), 0);
}

#[tokio::test]
async fn losing_the_connection_runs_each_completion_hook() {
    let (gateway, recorder) = recording();
    let mut rig = start(&gateway).await;
    for n in 1..=4 {
        open(&mut rig, n, &format!("{WATCH}?n=1&hold")).await;
        rig.json().await;
    }
    drop(rig);
    gateway.websocket_closed().await;
    assert_eq!(recorder.0.lock().unwrap().completed, ["CANCELLED"; 4]);
}

#[tokio::test(start_paused = true)]
async fn a_write_that_cannot_complete_is_a_disconnect_for_every_channel() {
    let (gateway, recorder) = recording();
    let mut rig = connect_with(&gateway, 2048);
    rig.open(endpoint()).await;
    let body = r#"{"path":"/v1/artists:chat","credit":2147483647}"#;
    open_with(&mut rig, 1, body).await;
    open_with(&mut rig, 2, body).await;
    say(&mut rig, 1, "flood:200").await;
    say(&mut rig, 2, "hi").await;
    // The client never reads, so the flood backs up into the socket.
    sleep(Duration::from_secs(31)).await;
    gateway.websocket_closed().await;
    assert_eq!(recorder.0.lock().unwrap().completed, ["CANCELLED"; 2]);
}

#[tokio::test(start_paused = true)]
async fn the_options_are_the_defaults_of_the_readme() {
    let options = WebSocketOptions::default();
    assert_eq!(options.max_channels, 100);
    assert_eq!(options.channel_buffer_bytes, 16 * 1024 * 1024);
    let _ = with_options(options);
}
