//! protocol 6.5.2 and 6.5.5: the frames of a channel connection that close it,
//! and the ones that are ignored.

use super::super::websocket::recording;
use super::super::wsfix::hub;
use super::super::wsrig::TEXT;
use super::{CHAT, WATCH, open, say, send, start, status_of, until_status};
use crate::gateway::WebSocketOptions;
use std::time::Duration;
use tokio::time::timeout;

async fn closes_with_1002(text: &str) {
    let mut rig = start(&hub()).await;
    rig.text(text).await;
    // A Close and nothing before it: no status frame goes with a framing error.
    assert_eq!(rig.closed().await.0, 1002, "{text}");
}

#[tokio::test]
async fn a_frame_that_is_not_a_channel_frame_closes_with_1002() {
    for text in [
        "[]",
        "1",
        r#""x""#,
        "null",
        "not json",
        "{}",
        r#"{"open":{"path":"/x"}}"#,
        r#"{"channel":1}"#,
        r#"{"channel":0,"end":{}}"#,
        r#"{"channel":-1,"end":{}}"#,
        r#"{"channel":2147483648,"end":{}}"#,
        r#"{"channel":1.5,"end":{}}"#,
        r#"{"channel":1.0,"end":{}}"#,
        r#"{"channel":1e0,"end":{}}"#,
        r#"{"channel":"1","end":{}}"#,
        r#"{"channel":null,"end":{}}"#,
        r#"{"channel":1,"end":{},"cancel":{}}"#,
        r#"{"channel":1,"end":{},"end":{}}"#,
        r#"{"channel":1,"channel":2,"end":{}}"#,
        r#"{"channel":1,"status":{"code":0}}"#,
        r#"{"channel":1,"error":{}}"#,
        r#"{"channel":1,"foo":1}"#,
        r#"{"channel":1,"open":{"path":"/v1/artists:chat"},"message":{}}"#,
    ] {
        closes_with_1002(text).await;
    }
}

#[tokio::test]
async fn a_frame_for_a_channel_never_opened_closes_with_1002() {
    for text in [
        r#"{"channel":1,"message":{}}"#,
        r#"{"channel":1,"end":{}}"#,
        r#"{"channel":1,"cancel":{}}"#,
        r#"{"channel":1,"credit":3}"#,
        r#"{"channel":2147483647,"cancel":{}}"#,
    ] {
        closes_with_1002(text).await;
    }
    // A number beyond the last opened is as unknown as one never used.
    let mut rig = start(&hub()).await;
    open(&mut rig, 3, CHAT).await;
    send(&mut rig, 4, "end", "{}").await;
    assert_eq!(rig.closed().await.0, 1002);
}

#[tokio::test]
async fn an_open_whose_number_is_not_larger_closes_with_1002() {
    for numbers in [[3, 3], [3, 2], [3, 1]] {
        let mut rig = start(&hub()).await;
        open(&mut rig, numbers[0], CHAT).await;
        open(&mut rig, numbers[1], CHAT).await;
        assert_eq!(rig.closed().await.0, 1002, "{numbers:?}");
    }
}

#[tokio::test]
async fn a_skipped_number_below_the_last_opened_is_ignored() {
    let mut rig = start(&hub()).await;
    open(&mut rig, 5, CHAT).await;
    send(&mut rig, 3, "message", "{}").await;
    send(&mut rig, 3, "cancel", "{}").await;
    say(&mut rig, 5, "ok").await;
    assert_eq!(rig.json().await["channel"], 5);
}

#[tokio::test]
async fn a_path_that_reaches_no_method_takes_no_slot() {
    let (gateway, _counts) = super::calls::counting(2);
    let mut rig = start(&gateway).await;
    for n in 1..=2 {
        open(&mut rig, n, &format!("{WATCH}?n=1&hold")).await;
        rig.json().await;
    }
    open(&mut rig, 3, "/nowhere").await;
    assert_eq!(status_of(&mut rig, 3).await["error"]["code"], 404);
    open(&mut rig, 4, "/v1/artists/miles").await;
    assert_eq!(
        super::reason(&status_of(&mut rig, 4).await),
        "WEBSOCKET_NOT_SUPPORTED"
    );
    open(&mut rig, 5, CHAT).await;
    assert_eq!(
        super::reason(&status_of(&mut rig, 5).await),
        "TOO_MANY_CHANNELS"
    );
}

#[tokio::test]
async fn a_call_cancelled_as_it_opens_still_reaches_its_completion_hook() {
    let (gateway, recorder) = recording();
    let mut rig = start(&gateway).await;
    for n in 1..=20 {
        open(&mut rig, n, CHAT).await;
        send(&mut rig, n, "cancel", "{}").await;
    }
    let all: Vec<u32> = (1..=20).collect();
    until_status(&mut rig, &all).await;
    drop(rig);
    gateway.websocket_closed().await;
    assert_eq!(recorder.0.lock().unwrap().completed, ["CANCELLED"; 20]);
}

#[tokio::test]
async fn a_refused_open_uses_its_number_up() {
    let mut rig = start(&hub()).await;
    open(&mut rig, 1, "/nowhere").await;
    assert_eq!(status_of(&mut rig, 1).await["error"]["code"], 404);
    open(&mut rig, 1, CHAT).await;
    assert_eq!(rig.closed().await.0, 1002);
}

#[tokio::test]
async fn frames_for_an_ended_channel_are_ignored() {
    let mut rig = start(&hub()).await;
    open(&mut rig, 1, &format!("{WATCH}?n=0")).await;
    assert_eq!(status_of(&mut rig, 1).await["status"]["name"], "OK");
    // What the client sent before it saw the status, and what is not even valid.
    say(&mut rig, 1, "late").await;
    send(&mut rig, 1, "end", "{}").await;
    send(&mut rig, 1, "cancel", "{}").await;
    send(&mut rig, 1, "credit", "5").await;
    send(&mut rig, 1, "credit", r#""junk""#).await;
    open(&mut rig, 2, CHAT).await;
    say(&mut rig, 2, "next").await;
    let frame = rig.json().await;
    assert_eq!(frame["channel"], 2);
    assert_eq!(frame["message"]["displayName"], "next");
    assert!(
        timeout(Duration::from_millis(50), rig.try_frame())
            .await
            .is_err(),
        "nothing else was sent"
    );
}

#[tokio::test]
async fn frames_for_a_channel_that_got_its_status_are_ignored_whatever_ended_it() {
    let mut rig = start(&hub()).await;
    open(&mut rig, 1, CHAT).await;
    say(&mut rig, 1, "fail:5").await;
    assert_eq!(status_of(&mut rig, 1).await["status"]["name"], "NOT_FOUND");
    for _ in 0..40 {
        say(&mut rig, 1, "again").await;
    }
    send(&mut rig, 1, "cancel", "{}").await;
    open(&mut rig, 2, CHAT).await;
    say(&mut rig, 2, "next").await;
    assert_eq!(rig.json().await["channel"], 2);
}

#[tokio::test]
async fn a_framing_error_cancels_every_call_and_runs_its_hooks() {
    let (gateway, recorder) = recording();
    let mut rig = start(&gateway).await;
    for n in 1..=3 {
        open(&mut rig, n, CHAT).await;
        say(&mut rig, n, "hi").await;
        rig.json().await;
    }
    rig.text("[]").await;
    assert_eq!(rig.closed().await.0, 1002);
    rig.close(1002).await;
    gateway.websocket_closed().await;
    assert_eq!(recorder.0.lock().unwrap().completed, ["CANCELLED"; 3]);
}

#[tokio::test]
async fn text_that_is_not_utf8_closes_with_1007_and_a_big_message_with_1009() {
    let mut rig = start(&hub()).await;
    rig.frame(TEXT, true, b"{\"channel\":1,\"end\":\"\xff\"}", true)
        .await;
    assert_eq!(rig.closed().await.0, 1007);
    let options = WebSocketOptions {
        max_message_bytes: 1024,
        ..Default::default()
    };
    let mut rig = start(&super::super::websocket::with_options(options)).await;
    open(&mut rig, 1, CHAT).await;
    say(&mut rig, 1, &"x".repeat(2000)).await;
    assert_eq!(rig.closed().await.0, 1009);
}

#[tokio::test]
async fn the_client_closing_ends_the_connection_with_a_close_and_no_status() {
    let (gateway, recorder) = recording();
    let mut rig = start(&gateway).await;
    open(&mut rig, 1, CHAT).await;
    say(&mut rig, 1, "hi").await;
    rig.json().await;
    rig.close(1000).await;
    assert_eq!(rig.closed().await.0, 1000);
    assert!(rig.try_frame().await.is_none());
    gateway.websocket_closed().await;
    assert_eq!(recorder.0.lock().unwrap().completed, ["CANCELLED"]);
}
