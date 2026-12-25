//! protocol 6.5.4: credit in both directions, the budget for what is received, and
//! the turns the channels take at the connection.

use super::super::websocket::with_options;
use super::super::wsfix::hub;
use super::super::wsrig::{Rig, connect_with};
use super::{
    CHAT, UPLOAD, WATCH, assert_refused, endpoint, open, open_with, say, send, start, status_of,
    until_status,
};
use crate::gateway::WebSocketOptions;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::time::timeout;

/// More credit than a test spends.
const MANY: u32 = 2_147_483_647;

/// Asserts that nothing is sent for a while.
async fn silent(rig: &mut Rig) {
    assert!(
        timeout(Duration::from_millis(100), rig.try_frame())
            .await
            .is_err(),
        "a frame was sent"
    );
}

/// The next frame that is a message, skipping credit frames.
async fn message(rig: &mut Rig) -> Value {
    loop {
        let frame = rig.json().await;
        if frame.get("credit").is_none() {
            return frame;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn the_handler_sends_only_while_it_has_credit_and_waits_otherwise() {
    let mut rig = start(&hub()).await;
    open_with(
        &mut rig,
        1,
        &format!(r#"{{"path":"{WATCH}?n=10","credit":3}}"#),
    )
    .await;
    for _ in 0..3 {
        assert_eq!(rig.json().await["message"]["displayName"], "watch");
    }
    silent(&mut rig).await;
    send(&mut rig, 1, "credit", "2").await;
    for _ in 0..2 {
        rig.json().await;
    }
    silent(&mut rig).await;
    send(&mut rig, 1, "credit", "100").await;
    let frames = until_status(&mut rig, &[1]).await.remove(&1).unwrap();
    assert_eq!(frames.len(), 6, "five messages and the status");
    assert_eq!(frames[5]["status"]["name"], "OK");
}

#[tokio::test(start_paused = true)]
async fn a_status_is_never_held_back_by_credit() {
    let mut rig = start(&hub()).await;
    open_with(
        &mut rig,
        1,
        &format!(r#"{{"path":"{WATCH}?n=5","credit":0}}"#),
    )
    .await;
    silent(&mut rig).await;
    send(&mut rig, 1, "cancel", "{}").await;
    assert_eq!(status_of(&mut rig, 1).await["status"]["name"], "CANCELLED");
    // Nor is a refusal.
    open_with(&mut rig, 2, r#"{"path":"/nowhere","credit":0}"#).await;
    assert_eq!(status_of(&mut rig, 2).await["error"]["code"], 404);
}

#[tokio::test(start_paused = true)]
async fn a_cancel_ends_a_call_whose_only_response_waits_for_credit() {
    let mut rig = start(&hub()).await;
    open_with(&mut rig, 1, &format!(r#"{{"path":"{UPLOAD}","credit":0}}"#)).await;
    send(&mut rig, 1, "end", "{}").await;
    // The handler has returned, and its response may not be sent.
    silent(&mut rig).await;
    send(&mut rig, 1, "cancel", "{}").await;
    let seen = until_status(&mut rig, &[1]).await;
    assert_eq!(seen[&1].len(), 1, "no response: {seen:?}");
    assert_eq!(seen[&1][0]["status"]["name"], "CANCELLED");
}

#[tokio::test(start_paused = true)]
async fn the_credit_of_one_channel_does_not_hold_back_another() {
    let mut rig = start(&hub()).await;
    open_with(
        &mut rig,
        1,
        &format!(r#"{{"path":"{WATCH}?n=5","credit":0}}"#),
    )
    .await;
    open(&mut rig, 2, &format!("{WATCH}?n=5")).await;
    let seen = until_status(&mut rig, &[2]).await;
    assert_eq!(seen[&2].len(), 6);
    assert!(!seen.contains_key(&1));
}

#[tokio::test]
async fn the_gateway_grants_8_more_each_time_the_handler_has_taken_8() {
    let mut rig = start(&hub()).await;
    open_with(
        &mut rig,
        1,
        &format!(r#"{{"path":"{CHAT}","credit":{MANY}}}"#),
    )
    .await;
    for round in 1..=2 {
        for i in 0..16 {
            say(&mut rig, 1, &format!("m{i}")).await;
        }
        let (mut messages, mut credits) = (0, 0);
        while messages < 16 {
            let frame = rig.json().await;
            if frame.get("credit").is_some() {
                assert_eq!(frame, json!({"channel": 1, "credit": 8}));
                credits += 1;
            } else {
                messages += 1;
            }
        }
        // The grant of the 16th is sent before its echo.
        assert_eq!(credits, 2, "round {round}");
    }
}

#[tokio::test]
async fn a_server_streaming_call_earns_no_grants() {
    let mut rig = start(&hub()).await;
    open(&mut rig, 1, "/v1/artists:search?hold").await;
    say(&mut rig, 1, "q").await;
    for _ in 0..2 {
        assert!(rig.json().await.get("message").is_some());
    }
    silent(&mut rig).await;
}

#[tokio::test]
async fn a_message_beyond_the_credit_ends_the_channel_with_credit_exceeded() {
    let mut rig = start(&hub()).await;
    open(&mut rig, 1, CHAT).await;
    open(&mut rig, 2, CHAT).await;
    // The handler takes the first and then stops taking, so 16 are all there is.
    say(&mut rig, 1, "sleep").await;
    for _ in 0..16 {
        say(&mut rig, 1, "x").await;
    }
    let status = status_of(&mut rig, 1).await;
    assert_refused(&status, 3, "INVALID_ARGUMENT", 400, "CREDIT_EXCEEDED");
    say(&mut rig, 2, "alive").await;
    assert_eq!(rig.json().await["channel"], 2);
}

#[tokio::test(start_paused = true)]
async fn both_sides_out_of_credit_recover_when_the_client_grants_more() {
    let mut rig = start(&hub()).await;
    open_with(&mut rig, 1, r#"{"path":"/v1/artists:chat","credit":0}"#).await;
    say(&mut rig, 1, "flood:3").await;
    for i in 0..15 {
        say(&mut rig, 1, &format!("y{i}")).await;
    }
    // The handler waits to send; the client has spent 16 and is owed no more yet.
    silent(&mut rig).await;
    send(&mut rig, 1, "credit", "3").await;
    let (mut messages, mut credits) = (0, 0);
    while messages < 3 {
        if message_or_credit(&mut rig, &mut credits).await {
            messages += 1;
        }
    }
    silent(&mut rig).await;
    send(&mut rig, 1, "credit", "100").await;
    while messages < 18 {
        if message_or_credit(&mut rig, &mut credits).await {
            messages += 1;
        }
    }
    assert_eq!(credits, 2);
}

async fn message_or_credit(rig: &mut Rig, credits: &mut u32) -> bool {
    let frame = rig.json().await;
    if frame.get("credit").is_some() {
        *credits += 1;
        false
    } else {
        true
    }
}

fn small_budget(bytes: usize) -> crate::gateway::Gateway<super::super::wsfix::Hub> {
    with_options(WebSocketOptions {
        channel_buffer_bytes: bytes,
        ..Default::default()
    })
}

#[tokio::test]
async fn the_channel_whose_message_would_pass_the_budget_ends_with_buffer_full() {
    let mut rig = start(&small_budget(2000)).await;
    open(&mut rig, 1, CHAT).await;
    say(&mut rig, 1, "sleep").await;
    for _ in 0..3 {
        say(&mut rig, 1, &"x".repeat(700)).await;
    }
    let status = status_of(&mut rig, 1).await;
    assert_refused(&status, 8, "RESOURCE_EXHAUSTED", 429, "BUFFER_FULL");
    // What the channel held is free once it ended.
    open(&mut rig, 2, CHAT).await;
    say(&mut rig, 2, &"y".repeat(700)).await;
    assert_eq!(rig.json().await["channel"], 2);
}

#[tokio::test]
async fn the_budget_is_shared_by_the_whole_connection() {
    let mut rig = start(&small_budget(2000)).await;
    open(&mut rig, 1, CHAT).await;
    open(&mut rig, 2, CHAT).await;
    say(&mut rig, 1, "sleep").await;
    for _ in 0..2 {
        say(&mut rig, 1, &"x".repeat(700)).await;
    }
    // Channel 1 holds about 1500; this one is the one that would pass 2000.
    say(&mut rig, 2, &"y".repeat(700)).await;
    let status = status_of(&mut rig, 2).await;
    assert_refused(&status, 8, "RESOURCE_EXHAUSTED", 429, "BUFFER_FULL");
    send(&mut rig, 1, "cancel", "{}").await;
    assert_eq!(status_of(&mut rig, 1).await["status"]["name"], "CANCELLED");
}

#[tokio::test]
async fn bytes_are_released_when_a_handler_takes_them() {
    let mut rig = start(&small_budget(2000)).await;
    open_with(
        &mut rig,
        1,
        &format!(r#"{{"path":"{CHAT}","credit":{MANY}}}"#),
    )
    .await;
    for _ in 0..30 {
        say(&mut rig, 1, &"x".repeat(700)).await;
        assert!(message(&mut rig).await.get("message").is_some());
    }
}

#[tokio::test]
async fn one_message_over_the_whole_budget_is_refused_at_once() {
    let mut rig = start(&small_budget(2000)).await;
    open(&mut rig, 1, CHAT).await;
    say(&mut rig, 1, &"x".repeat(3000)).await;
    let status = status_of(&mut rig, 1).await;
    assert_refused(&status, 8, "RESOURCE_EXHAUSTED", 429, "BUFFER_FULL");
}

#[tokio::test]
async fn waiting_channels_are_written_in_turn() {
    // A small socket keeps the shared queue full, so both handlers wait.
    let mut rig = connect_with(&hub(), 4096);
    rig.open(endpoint()).await;
    let body = r#"{"path":"/v1/artists:chat","credit":2147483647}"#;
    open_with(&mut rig, 1, body).await;
    open_with(&mut rig, 2, body).await;
    say(&mut rig, 1, "flood:60").await;
    say(&mut rig, 2, "flood:60").await;
    let mut order = Vec::new();
    while order.len() < 120 {
        let frame = message(&mut rig).await;
        order.push(frame["channel"].as_u64().unwrap());
    }
    // Waiting senders are served in order, so neither runs far ahead of the other
    // while both have something to send: the first of channel 2 is among the
    // first queueful, and no run of one channel outlasts a few turns.
    let first = order.iter().position(|n| *n == 2).unwrap();
    assert!(first < 30, "{order:?}");
    let last = order
        .iter()
        .rposition(|n| *n == 1)
        .unwrap()
        .min(order.iter().rposition(|n| *n == 2).unwrap());
    let (mut run, mut longest) = (0, 0);
    for pair in order[first..last].windows(2) {
        run = if pair[0] == pair[1] { run + 1 } else { 0 };
        longest = longest.max(run);
    }
    assert!(longest < 12, "{order:?}");
}
