//! protocol 6.4.9 and 6.4.10: the deadline, shutdown, ping, idle and write
//! timeouts, and backpressure. Time is paused, so a timer is exact and a test
//! does not sleep.

use super::super::wsfix::{Hub, hub};
use super::super::wsrig::{PING, PONG, TEXT, connect, connect_with};
use super::{artist, chat, open_chat, recording, with_options};
use crate::gateway::WebSocketOptions;
use futures_channel::mpsc;
use std::time::Duration;
use tokio::time::{Instant, sleep, timeout};

const SLEEP: &str = r#"{"name":"a","displayName":"sleep"}"#;

#[tokio::test(start_paused = true)]
async fn the_deadline_covers_the_whole_call_from_the_upgrade_request() {
    let mut rig = connect(&hub());
    let started = Instant::now();
    rig.open(chat().header("Grpc-Timeout", "2S")).await;
    sleep(Duration::from_millis(1500)).await;
    rig.message(SLEEP).await;
    let (status, code, reason) = rig.finish().await;
    assert!(
        started.elapsed() < Duration::from_millis(2100),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(
        status["status"],
        serde_json::json!({"code": 4, "name": "DEADLINE_EXCEEDED"})
    );
    assert_eq!(status["error"]["message"], "The deadline expired.");
    assert_eq!(status["error"]["code"], 504);
    assert_eq!(status["error"]["details"][0]["reason"], "DEADLINE_EXCEEDED");
    assert_eq!((code, reason.as_str()), (4004, "DEADLINE_EXCEEDED"));
}

#[tokio::test(start_paused = true)]
async fn without_a_timeout_no_deadline_is_added() {
    let options = WebSocketOptions {
        idle_timeout: Duration::from_secs(86_400),
        ..Default::default()
    };
    let mut rig = connect(&with_options(options));
    rig.open(chat()).await;
    rig.message(SLEEP).await;
    sleep(Duration::from_secs(3600)).await;
    // An hour on, only pings have arrived.
    while let Ok(Some(frame)) = timeout(Duration::from_millis(1), rig.try_frame()).await {
        assert_eq!(frame.op, PING);
    }
}

#[tokio::test]
async fn shutdown_ends_open_calls_with_unavailable_and_refuses_new_ones() {
    let gateway = hub();
    let mut rig = open_chat(&gateway).await;
    rig.message(SLEEP).await;
    assert_eq!(gateway.websocket_calls(), 1);
    gateway.shutdown();
    let (status, code, reason) = rig.finish().await;
    assert_eq!(
        status["status"],
        serde_json::json!({"code": 14, "name": "UNAVAILABLE"})
    );
    assert_eq!(status["error"]["message"], "The server is shutting down.");
    assert_eq!(status["error"]["details"][0]["reason"], "SHUTTING_DOWN");
    assert_eq!((code, reason.as_str()), (4014, "UNAVAILABLE"));
    gateway.websocket_closed().await;
    assert_eq!(gateway.websocket_calls(), 0);
    let resp = connect(&gateway).http(chat()).await;
    assert_eq!(
        (resp.status, resp.reason().as_str()),
        (503, "SHUTTING_DOWN")
    );
}

#[tokio::test(start_paused = true)]
async fn the_server_pings_on_its_interval() {
    let mut rig = open_chat(&hub()).await;
    let started = Instant::now();
    let ping = rig.frame_in().await;
    assert_eq!(ping.op, PING);
    assert_eq!(started.elapsed(), Duration::from_secs(30));
}

#[tokio::test(start_paused = true)]
async fn silence_for_the_idle_timeout_is_a_disconnect_with_1001() {
    let (gateway, recorder) = recording();
    let mut rig = open_chat(&gateway).await;
    let started = Instant::now();
    let (code, _) = rig.closed().await;
    assert_eq!(code, 1001);
    assert_eq!(started.elapsed(), Duration::from_secs(60));
    rig.close(1001).await;
    assert!(
        rig.try_frame().await.is_none(),
        "no status after an idle close"
    );
    tokio::task::yield_now().await;
    assert_eq!(recorder.0.lock().unwrap().completed, ["CANCELLED"]);
}

#[tokio::test(start_paused = true)]
async fn any_frame_resets_the_idle_timer_a_pong_included() {
    let mut rig = open_chat(&hub()).await;
    sleep(Duration::from_secs(45)).await;
    rig.frame(PONG, true, b"", true).await;
    sleep(Duration::from_secs(50)).await;
    // 95 s in, past a first idle period: still open.
    rig.message(r#"{"name":"a","displayName":"b"}"#).await;
    loop {
        let frame = rig.frame_in().await;
        if frame.op == TEXT {
            break;
        }
        assert_eq!(frame.op, PING);
    }
    let started = Instant::now();
    assert_eq!(rig.closed().await.0, 1001);
    assert_eq!(started.elapsed(), Duration::from_secs(60));
}

#[tokio::test(start_paused = true)]
async fn the_frames_of_a_slow_fragmented_message_keep_the_connection_alive() {
    let mut rig = open_chat(&hub()).await;
    let text = br#"{"message":{"name":"a","displayName":"b"}}"#;
    for (i, chunk) in text.chunks(15).enumerate() {
        let last = (i + 1) * 15 >= text.len();
        rig.frame(if i == 0 { TEXT } else { 0 }, last, chunk, true)
            .await;
        if !last {
            sleep(Duration::from_secs(40)).await;
        }
    }
    loop {
        let frame = rig.frame_in().await;
        if frame.op == TEXT {
            assert!(
                String::from_utf8(frame.payload)
                    .unwrap()
                    .contains("displayName")
            );
            break;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_write_that_cannot_complete_is_a_disconnect() {
    let (gateway, recorder) = recording();
    let mut rig = connect_with(&gateway, 2048);
    rig.open(chat()).await;
    // The client never reads, so the flood backs up into the socket.
    rig.message(r#"{"name":"a","displayName":"flood:200"}"#)
        .await;
    sleep(Duration::from_secs(31)).await;
    assert_eq!(recorder.0.lock().unwrap().completed, ["CANCELLED"]);
    let mut texts = 0;
    while let Some(frame) = rig.try_frame().await {
        assert_ne!(
            frame.op, 8,
            "no Close can be sent to a client that does not read"
        );
        if frame.op == TEXT {
            assert!(!String::from_utf8_lossy(&frame.payload).contains("\"status\""));
            texts += 1;
        }
    }
    assert!(
        texts < 200,
        "the handler was slowed, not buffered without bound"
    );
}

#[tokio::test(start_paused = true)]
async fn when_the_receive_buffer_is_full_the_gateway_stops_reading() {
    let options = WebSocketOptions {
        receive_queue: 1,
        ..Default::default()
    };
    let mut rig = connect_with(&with_options(options), 4096);
    rig.open(chat()).await;
    rig.message(SLEEP).await;
    // The handler never reads again, so the gateway stops, and the client's
    // writes stop with it.
    let text = format!(r#"{{"message":{}}}"#, artist("a", &"x".repeat(1000)));
    let writing = async {
        for _ in 0..200 {
            rig.text(&text).await;
        }
    };
    assert!(
        timeout(Duration::from_secs(20), writing).await.is_err(),
        "the client was not stopped"
    );
}

#[tokio::test]
async fn the_send_queue_is_bounded_and_a_full_one_makes_the_handler_wait() {
    use crate::gateway::Duplex;
    let (tx, mut rx) = mpsc::channel(1);
    let codec = &super::super::wsfix::CODECS[0];
    let (mut duplex, _link) = Duplex::open(codec, "d", "m", false, 1, tx);
    let artist = super::Artist::default();
    let mut accepted = 0;
    loop {
        let sent = timeout(Duration::from_millis(50), duplex.send(&artist)).await;
        match sent {
            Ok(result) => {
                result.unwrap();
                accepted += 1;
            }
            Err(_) => break,
        }
        assert!(accepted < 10, "the queue never filled");
    }
    assert!((1..=3).contains(&accepted), "{accepted}");
    // Reading one makes room.
    futures_util::StreamExt::next(&mut rx).await.unwrap();
    timeout(Duration::from_secs(1), duplex.send(&artist))
        .await
        .unwrap()
        .unwrap();
    let _: Option<Hub> = None;
}
