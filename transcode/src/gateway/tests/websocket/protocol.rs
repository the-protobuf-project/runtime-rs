//! protocol 6.4.9 and 6.4.10: protocol-level closes, sizes, fragments, control
//! frames. These close with no `status` frame.

use super::super::wsfix::hub;
use super::super::wsrig::{CLOSE, PING, PONG, TEXT, connect};
use super::{chat, open_chat, with_options};
use crate::gateway::WebSocketOptions;

const ECHO: &str = r#"{"message":{"name":"é","displayName":"b"}}"#;

async fn expect_close_without_status(mut rig: super::Rig, code: u16) {
    let (got, _) = rig.closed().await;
    assert_eq!(got, code);
    // Nothing is sent after the Close but the end of the connection, and the
    // gateway waited for the client's own Close or hang-up.
    rig.close(got).await;
    assert!(rig.try_frame().await.is_none());
}

#[tokio::test]
async fn an_unmasked_client_frame_is_1002() {
    let mut rig = open_chat(&hub()).await;
    rig.frame(TEXT, true, br#"{"end":{}}"#, false).await;
    expect_close_without_status(rig, 1002).await;
}

#[tokio::test]
async fn framing_errors_are_1002() {
    // Reserved bit, a fragmented control frame, an unknown opcode, a data
    // frame continuing nothing.
    for first in [0xc1u8, 0x09, 0x83, 0x80] {
        let mut rig = open_chat(&hub()).await;
        rig.frame_bits(first, b"x", true).await;
        expect_close_without_status(rig, 1002).await;
    }
}

#[tokio::test]
async fn a_malformed_or_unlisted_close_from_the_client_is_1002() {
    let mut rig = open_chat(&hub()).await;
    rig.frame(CLOSE, true, &[0x03], true).await;
    expect_close_without_status(rig, 1002).await;
    for code in [1005u16, 1006, 999, 1015] {
        let mut rig = open_chat(&hub()).await;
        rig.close(code).await;
        assert_eq!(rig.closed().await.0, 1002, "{code}");
    }
    // A private-use code is fine and echoed.
    let mut rig = open_chat(&hub()).await;
    rig.close(4999).await;
    assert_eq!(rig.closed().await.0, 4999);
}

/// RFC 6455 8.1: invalid UTF-8 in any text, a Close reason included, fails the
/// connection with `1007`.
#[tokio::test]
async fn a_close_reason_that_is_not_utf8_is_1007() {
    let mut rig = open_chat(&hub()).await;
    rig.frame(CLOSE, true, &[0x03, 0xe8, 0xff], true).await;
    assert_eq!(rig.closed().await.0, 1007);
}

#[tokio::test]
async fn invalid_utf8_is_1007() {
    let mut rig = open_chat(&hub()).await;
    rig.frame(TEXT, true, b"{\"message\":\"\xff\"}", true).await;
    expect_close_without_status(rig, 1007).await;
}

#[tokio::test]
async fn a_character_split_across_fragments_is_valid_and_invalid_bytes_split_are_not() {
    let whole = ECHO.as_bytes();
    let at = whole.iter().position(|b| *b == 0xc3).unwrap() + 1;
    let mut rig = open_chat(&hub()).await;
    rig.frame(TEXT, false, &whole[..at], true).await;
    rig.frame(0, true, &whole[at..], true).await;
    // The message arrives whole: it is an artist named "é".
    assert!(rig.json().await["message"]["name"] == "é");

    let mut rig = open_chat(&hub()).await;
    rig.frame(TEXT, false, b"{\"message\":\"\xc3", true).await;
    rig.frame(0, true, b"(\"}", true).await;
    expect_close_without_status(rig, 1007).await;
}

#[tokio::test]
async fn control_frames_between_fragments_are_answered_and_do_not_break_the_message() {
    let mut rig = open_chat(&hub()).await;
    let text = br#"{"message":{"name":"a","displayName":"b"}}"#;
    rig.frame(TEXT, false, &text[..10], true).await;
    rig.frame(PING, true, b"mid", true).await;
    rig.frame(0, false, &text[10..20], true).await;
    rig.frame(PONG, true, b"", true).await;
    rig.frame(0, true, &text[20..], true).await;
    let pong = rig.frame_in().await;
    assert_eq!((pong.op, pong.payload.as_slice()), (PONG, &b"mid"[..]));
    assert_eq!(rig.json().await["message"]["displayName"], "b");
}

#[tokio::test]
async fn an_oversize_message_is_1009_as_soon_as_it_exceeds_the_limit() {
    let gateway = with_options(WebSocketOptions {
        max_message_bytes: 1024,
        ..Default::default()
    });
    // One frame.
    let mut rig = connect(&gateway);
    rig.open(chat()).await;
    rig.frame(TEXT, true, &vec![b'x'; 2000], true).await;
    expect_close_without_status(rig, 1009).await;
    // Fragments are counted together, and the close does not wait for the
    // final one.
    let mut rig = connect(&gateway);
    rig.open(chat()).await;
    rig.frame(TEXT, false, &[b'x'; 600], true).await;
    rig.frame(0, false, &[b'x'; 600], true).await;
    expect_close_without_status(rig, 1009).await;
    // Exactly at the limit is fine.
    let mut rig = connect(&gateway);
    rig.open(chat()).await;
    let base = r#"{"message":{"name":"a","displayName":"b"}}"#;
    let message = format!("{base}{}", " ".repeat(1024 - base.len()));
    assert_eq!(message.len(), 1024);
    rig.text(&message).await;
    assert!(rig.json().await.get("message").is_some());
}

#[tokio::test]
async fn a_ping_is_answered_with_its_payload() {
    let mut rig = open_chat(&hub()).await;
    rig.frame(PING, true, b"hello", true).await;
    let pong = rig.frame_in().await;
    assert_eq!((pong.op, pong.payload.as_slice()), (PONG, &b"hello"[..]));
}
