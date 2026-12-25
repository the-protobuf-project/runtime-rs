//! protocol 6.5.3 and 6.5.5: calls on channels, side by side, and how each ends.

use super::super::websocket::{Recorder, recording, with_options};
use super::super::wsfix::{Hub, builder, hub};
use super::{
    CHAT, UPLOAD, WATCH, assert_refused, open, open_with, say, send, start, status_of, until_status,
};
use crate::error::{Code, Error, Result};
use crate::gateway::{Call, Dispatcher, Duplex, Stream, WebSocketOptions};
use crate::middleware::{Interceptor, RouteCx};
use crate::route::MethodInfo;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::time::{Instant, sleep, timeout};

#[tokio::test]
async fn frames_have_the_shape_of_the_readme() {
    let mut rig = start(&hub()).await;
    open(&mut rig, 1, &format!("{WATCH}?n=1")).await;
    let message = rig.frame_in().await;
    assert_eq!(
        String::from_utf8(message.payload).unwrap(),
        r#"{"channel":1,"message":{"name":"artists/0","displayName":"watch"}}"#
    );
    let status = rig.frame_in().await;
    assert_eq!(
        String::from_utf8(status.payload).unwrap(),
        r#"{"channel":1,"status":{"code":0,"name":"OK"}}"#
    );
}

#[tokio::test]
async fn a_failure_has_error_and_trailers_after_status_in_that_order() {
    let mut rig = start(&hub()).await;
    open(&mut rig, 4, UPLOAD).await;
    say(&mut rig, 4, "trailers").await;
    say(&mut rig, 4, "fail:5").await;
    let status = status_of(&mut rig, 4).await;
    let keys: Vec<&String> = status.as_object().unwrap().keys().collect();
    assert_eq!(keys, ["channel", "status", "error", "trailers"]);
    assert_refused(&status, 5, "NOT_FOUND", 404, "NOT_FOUND");
    assert_eq!(
        status["trailers"],
        serde_json::json!({"x-request-id": "r-1"})
    );
}

#[tokio::test]
async fn two_calls_interleave_and_each_keeps_its_order() {
    let mut rig = start(&hub()).await;
    open(&mut rig, 1, CHAT).await;
    open(&mut rig, 2, CHAT).await;
    for i in 0..10 {
        say(&mut rig, 1, &format!("a{i}")).await;
        say(&mut rig, 2, &format!("b{i}")).await;
    }
    let mut got: [Vec<String>; 2] = Default::default();
    while got[0].len() + got[1].len() < 20 {
        let frame = rig.json().await;
        if frame.get("credit").is_some() {
            continue;
        }
        let n = usize::try_from(frame["channel"].as_u64().unwrap()).unwrap();
        got[n - 1].push(
            frame["message"]["displayName"]
                .as_str()
                .unwrap()
                .to_string(),
        );
    }
    for (i, side) in ["a", "b"].iter().enumerate() {
        let want: Vec<String> = (0..10).map(|n| format!("{side}{n}")).collect();
        assert_eq!(got[i], want);
    }
}

#[tokio::test]
async fn a_call_that_fails_does_not_end_the_other() {
    let (gateway, recorder) = recording();
    let mut rig = start(&gateway).await;
    open(&mut rig, 1, CHAT).await;
    open(&mut rig, 2, CHAT).await;
    say(&mut rig, 2, "before").await;
    say(&mut rig, 1, "fail:5").await;
    let seen = until_status(&mut rig, &[1]).await;
    assert_refused(seen[&1].last().unwrap(), 5, "NOT_FOUND", 404, "NOT_FOUND");
    say(&mut rig, 2, "after").await;
    let mut texts = Vec::new();
    for frame in seen.get(&2).into_iter().flatten() {
        texts.push(
            frame["message"]["displayName"]
                .as_str()
                .unwrap()
                .to_string(),
        );
    }
    while texts.len() < 2 {
        let frame = rig.json().await;
        assert_eq!(frame["channel"], 2, "{frame}");
        texts.push(
            frame["message"]["displayName"]
                .as_str()
                .unwrap()
                .to_string(),
        );
    }
    assert_eq!(texts, ["before", "after"]);
    assert_eq!(recorder.0.lock().unwrap().completed, ["NOT_FOUND"]);
}

#[tokio::test]
async fn server_streaming_takes_the_request_from_the_open_and_refuses_a_message() {
    let mut rig = start(&hub()).await;
    open(&mut rig, 1, &format!("{WATCH}?n=1&hold")).await;
    assert_eq!(rig.json().await["message"]["displayName"], "watch");
    say(&mut rig, 1, "unwanted").await;
    let status = status_of(&mut rig, 1).await;
    assert_refused(&status, 3, "INVALID_ARGUMENT", 400, "UNEXPECTED_MESSAGE");
}

#[tokio::test]
async fn server_streaming_with_a_body_takes_exactly_one_message() {
    let mut rig = start(&hub()).await;
    open(&mut rig, 1, "/v1/artists:search?n=1&hold").await;
    say(&mut rig, 1, "q").await;
    assert_eq!(rig.json().await["message"]["displayName"], "q");
    say(&mut rig, 1, "again").await;
    let status = status_of(&mut rig, 1).await;
    assert_refused(&status, 3, "INVALID_ARGUMENT", 400, "UNEXPECTED_MESSAGE");
}

#[tokio::test]
async fn client_streaming_answers_after_end_and_then_gives_its_status() {
    let mut rig = start(&hub()).await;
    open(&mut rig, 1, UPLOAD).await;
    say(&mut rig, 1, "x").await;
    say(&mut rig, 1, "y").await;
    send(&mut rig, 1, "end", "{}").await;
    let frames = until_status(&mut rig, &[1]).await.remove(&1).unwrap();
    assert_eq!(frames.len(), 2, "{frames:?}");
    assert_eq!(
        frames[0],
        serde_json::json!({"channel": 1, "message": {"name": "shelves/s1", "displayName": "shelves/s1/x,shelves/s1/y"}})
    );
    assert_eq!(
        frames[1],
        serde_json::json!({"channel": 1, "status": {"code": 0, "name": "OK"}})
    );
}

#[tokio::test]
async fn end_closes_only_the_clients_side_of_a_bidirectional_call() {
    let mut rig = start(&hub()).await;
    open(&mut rig, 1, CHAT).await;
    say(&mut rig, 1, "last").await;
    send(&mut rig, 1, "end", "{}").await;
    assert_eq!(rig.json().await["message"]["displayName"], "last");
    // The handler returned after the end, and its status ends the call.
    assert_eq!(status_of(&mut rig, 1).await["status"]["name"], "OK");
}

#[tokio::test]
async fn a_frame_after_end_and_a_message_that_cannot_be_decoded_end_the_channel() {
    let mut rig = start(&hub()).await;
    open(&mut rig, 1, UPLOAD).await;
    send(&mut rig, 1, "end", "{}").await;
    say(&mut rig, 1, "late").await;
    let status = status_of(&mut rig, 1).await;
    assert_refused(&status, 3, "INVALID_ARGUMENT", 400, "MESSAGE_AFTER_END");
    open(&mut rig, 2, CHAT).await;
    send(&mut rig, 2, "message", r#""not an artist""#).await;
    assert_eq!(status_of(&mut rig, 2).await["status"]["code"], 3);
    // A second end is a frame after end too.
    open(&mut rig, 3, UPLOAD).await;
    send(&mut rig, 3, "end", "{}").await;
    send(&mut rig, 3, "end", "{}").await;
    let status = status_of(&mut rig, 3).await;
    assert_refused(&status, 3, "INVALID_ARGUMENT", 400, "MESSAGE_AFTER_END");
}

#[tokio::test]
async fn a_handler_that_panics_ends_its_channel_with_internal() {
    let mut rig = start(&hub()).await;
    open(&mut rig, 1, UPLOAD).await;
    open(&mut rig, 2, CHAT).await;
    say(&mut rig, 1, "panic").await;
    assert_eq!(status_of(&mut rig, 1).await["status"]["name"], "INTERNAL");
    say(&mut rig, 2, "alive").await;
    assert_eq!(rig.json().await["channel"], 2);
}

#[tokio::test]
async fn cancel_ends_the_call_with_cancelled_and_only_that_one() {
    let (gateway, recorder) = recording();
    let mut rig = start(&gateway).await;
    open(&mut rig, 1, &format!("{WATCH}?n=1&hold")).await;
    open(&mut rig, 2, CHAT).await;
    assert_eq!(rig.json().await["channel"], 1);
    send(&mut rig, 1, "cancel", "{}").await;
    let status = status_of(&mut rig, 1).await;
    assert_refused(&status, 1, "CANCELLED", 499, "CANCELLED");
    say(&mut rig, 2, "still").await;
    assert_eq!(rig.json().await["message"]["displayName"], "still");
    assert_eq!(recorder.0.lock().unwrap().completed, ["CANCELLED"]);
}

#[tokio::test]
async fn cancel_racing_the_status_leaves_exactly_one_status_per_channel() {
    let mut rig = start(&hub()).await;
    let total = 60;
    for n in 1..=total {
        open(&mut rig, n, &format!("{WATCH}?n=0")).await;
        send(&mut rig, n, "cancel", "{}").await;
    }
    let all: Vec<u32> = (1..=total).collect();
    let seen = until_status(&mut rig, &all).await;
    for (n, frames) in &seen {
        let statuses: Vec<_> = frames
            .iter()
            .filter(|f| f.get("status").is_some())
            .collect();
        assert_eq!(statuses.len(), 1, "channel {n}: {frames:?}");
        let name = statuses[0]["status"]["name"].as_str().unwrap();
        assert!(["OK", "CANCELLED"].contains(&name), "{name}");
    }
    // Nothing else follows: the next frame is the answer to a new call.
    open(&mut rig, total + 1, CHAT).await;
    say(&mut rig, total + 1, "barrier").await;
    assert_eq!(rig.json().await["channel"], total + 1);
}

/// A dispatcher that counts the handlers running and the ones that returned.
#[derive(Debug, Default)]
pub struct Counting {
    pub running: AtomicUsize,
    pub peak: AtomicUsize,
    pub returned: AtomicUsize,
}

/// Counts a handler until it is dropped, however it ends.
struct Running<'a>(&'a Counting);

impl<'a> Running<'a> {
    fn new(counts: &'a Counting) -> Self {
        let now = counts.running.fetch_add(1, Ordering::SeqCst) + 1;
        counts.peak.fetch_max(now, Ordering::SeqCst);
        Self(counts)
    }
}

impl Drop for Running<'_> {
    fn drop(&mut self) {
        self.0.running.fetch_sub(1, Ordering::SeqCst);
        self.0.returned.fetch_add(1, Ordering::SeqCst);
    }
}

impl Dispatcher for Arc<Counting> {
    async fn dispatch(&self, call: &Call<'_>) -> Result<crate::gateway::Reply> {
        Hub.dispatch(call).await
    }

    async fn dispatch_stream(&self, call: &Call<'_>, out: &mut Stream<'_>) -> Result<()> {
        let _running = Running::new(self);
        Hub.dispatch_stream(call, out).await
    }

    async fn dispatch_duplex(&self, call: &Call<'_>, conn: &mut Duplex<'_>) -> Result<()> {
        let _running = Running::new(self);
        Hub.dispatch_duplex(call, conn).await
    }

    fn supports_websocket(&self, method: &MethodInfo) -> bool {
        Hub.supports_websocket(method)
    }

    fn preflight(&self, call: &Call<'_>) -> Result<()> {
        Hub.preflight(call)
    }
}

pub fn counting(max_channels: usize) -> (crate::gateway::Gateway<Arc<Counting>>, Arc<Counting>) {
    let counts = Arc::new(Counting::default());
    let options = WebSocketOptions {
        max_channels,
        ..Default::default()
    };
    let gateway = builder(Arc::clone(&counts)).websocket(options).build();
    (gateway, counts)
}

#[tokio::test]
async fn a_channel_over_the_limit_is_refused_until_one_is_over() {
    let (gateway, counts) = counting(3);
    let mut rig = start(&gateway).await;
    for n in 1..=3 {
        open(&mut rig, n, &format!("{WATCH}?n=1&hold")).await;
        assert_eq!(rig.json().await["channel"], n);
    }
    open(&mut rig, 4, CHAT).await;
    let status = status_of(&mut rig, 4).await;
    assert_refused(&status, 8, "RESOURCE_EXHAUSTED", 429, "TOO_MANY_CHANNELS");
    // A refused open used its number up, and takes no slot.
    assert_eq!(counts.running.load(Ordering::SeqCst), 3);
    send(&mut rig, 2, "cancel", "{}").await;
    assert_eq!(status_of(&mut rig, 2).await["status"]["name"], "CANCELLED");
    // The slot was free before the client could see the status.
    open(&mut rig, 5, CHAT).await;
    say(&mut rig, 5, "in").await;
    assert_eq!(rig.json().await["channel"], 5);
}

#[tokio::test]
async fn a_slot_is_held_until_the_handler_has_returned() {
    let (gateway, counts) = counting(2);
    let mut rig = start(&gateway).await;
    for n in 1..=50 {
        open(&mut rig, n, &format!("{WATCH}?n=1&hold")).await;
        assert_eq!(rig.json().await["channel"], n);
        send(&mut rig, n, "cancel", "{}").await;
        let status = status_of(&mut rig, n).await;
        assert_eq!(status["status"]["name"], "CANCELLED");
        // By the time the client sees the status the handler is gone.
        assert_eq!(
            counts.returned.load(Ordering::SeqCst),
            usize::try_from(n).unwrap()
        );
    }
}

#[tokio::test]
async fn opening_and_cancelling_in_a_loop_never_runs_more_handlers_than_the_limit() {
    let (gateway, counts) = counting(4);
    let mut rig = start(&gateway).await;
    let total = 400;
    for n in 1..=total {
        open(&mut rig, n, &format!("{WATCH}?n=0&hold")).await;
        send(&mut rig, n, "cancel", "{}").await;
    }
    let all: Vec<u32> = (1..=total).collect();
    let seen = until_status(&mut rig, &all).await;
    let refused = seen
        .values()
        .filter(|frames| reason_of(frames.last().unwrap()) == "TOO_MANY_CHANNELS")
        .count();
    assert!(
        seen.values().all(|frames| frames.len() == 1),
        "one status each"
    );
    assert!(counts.peak.load(Ordering::SeqCst) <= 4);
    assert!(
        refused < 400,
        "some handlers ran, and some opens were refused"
    );
    drop(rig);
    gateway.websocket_closed().await;
    assert_eq!(counts.running.load(Ordering::SeqCst), 0);
}

fn reason_of(status: &serde_json::Value) -> &str {
    super::reason(status)
}

#[tokio::test(start_paused = true)]
async fn the_deadline_is_per_channel_and_starts_at_its_open() {
    let options = WebSocketOptions {
        idle_timeout: Duration::from_secs(86_400),
        ..Default::default()
    };
    let mut rig = start(&with_options(options)).await;
    let started = Instant::now();
    let timeout_of =
        |s: &str| format!(r#"{{"path":"/v1/artists:chat","metadata":{{"grpc-timeout":"{s}"}}}}"#);
    open_with(&mut rig, 1, &timeout_of("2S")).await;
    say(&mut rig, 1, "sleep").await;
    open(&mut rig, 2, CHAT).await;
    say(&mut rig, 2, "sleep").await;
    sleep(Duration::from_millis(1500)).await;
    open_with(&mut rig, 3, &timeout_of("2S")).await;
    say(&mut rig, 3, "sleep").await;
    let status = status_of(&mut rig, 1).await;
    assert_refused(&status, 4, "DEADLINE_EXCEEDED", 504, "DEADLINE_EXCEEDED");
    assert_eq!(started.elapsed(), Duration::from_secs(2));
    let status = status_of(&mut rig, 3).await;
    assert_eq!(status["status"]["name"], "DEADLINE_EXCEEDED");
    assert_eq!(started.elapsed(), Duration::from_millis(3500));
    // The channel without a deadline is still waiting.
    assert!(
        timeout(Duration::from_secs(3600), rig.json())
            .await
            .is_err(),
        "channel 2 has no deadline"
    );
}

/// Refuses a call that carries no `Authorization`.
struct Gate;

impl Interceptor for Gate {
    fn name(&self) -> &'static str {
        "gate"
    }

    fn on_route(&self, cx: &mut RouteCx<'_>) -> Result<()> {
        if cx.headers.contains_key("authorization") {
            return Ok(());
        }
        Err(Box::new(
            Error::new(Code::Unauthenticated, "Sign in.").with_error_info(
                "UNAUTHENTICATED",
                "music.example.com",
                [],
            ),
        ))
    }
}

#[tokio::test]
async fn middleware_runs_for_each_channel_and_refuses_it_alone() {
    let recorder = Recorder::default();
    let gateway = builder(Hub).layer(Gate).layer(recorder.clone()).build();
    let mut rig = start(&gateway).await;
    open(&mut rig, 1, CHAT).await;
    let status = status_of(&mut rig, 1).await;
    assert_refused(&status, 16, "UNAUTHENTICATED", 401, "UNAUTHENTICATED");
    // The refusal reached the completion hook, as it does before a `101`.
    assert_eq!(recorder.0.lock().unwrap().completed, ["UNAUTHENTICATED"]);
    open_with(
        &mut rig,
        2,
        r#"{"path":"/v1/artists:chat","metadata":{"authorization":"Bearer t"}}"#,
    )
    .await;
    say(&mut rig, 2, "in").await;
    assert_eq!(rig.json().await["channel"], 2);
}

#[tokio::test]
async fn the_binding_failures_of_6_4_are_the_statuses_of_a_channel() {
    let mut rig = start(&hub()).await;
    open(&mut rig, 1, &format!("{WATCH}?bogus=1")).await;
    let status = status_of(&mut rig, 1).await;
    assert_eq!(status["status"]["name"], "INVALID_ARGUMENT");
    assert_eq!(status["error"]["code"], 400);
    // The subprotocol is the codec: `alt` plays no part, as in 6.4.4.
    open(&mut rig, 2, &format!("{WATCH}?alt=proto&n=0")).await;
    let status = status_of(&mut rig, 2).await;
    assert_eq!(status["status"]["name"], "OK", "{status}");
}

#[tokio::test]
async fn the_completion_hook_runs_for_each_channel_with_its_outcome() {
    let (gateway, recorder) = recording();
    let mut rig = start(&gateway).await;
    open(&mut rig, 1, &format!("{WATCH}?n=0")).await;
    status_of(&mut rig, 1).await;
    open(&mut rig, 2, &format!("{WATCH}?n=0&fail=5")).await;
    status_of(&mut rig, 2).await;
    sleep(Duration::from_millis(10)).await;
    let mut completed = recorder.0.lock().unwrap().completed.clone();
    completed.sort();
    assert_eq!(completed, ["NOT_FOUND", "OK"]);
}
