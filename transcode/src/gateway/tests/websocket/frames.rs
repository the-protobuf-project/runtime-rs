//! protocol 6.4.5 to 6.4.8: the frames, the status, the close codes.

use super::super::fixtures::DOMAIN;
use super::super::wsfix::{CODECS, Hub, METHODS, ROUTES, builder, hub};
use super::super::wsrig::{BINARY, TEXT, connect, upgrade};
#[cfg(feature = "proto")]
use super::chat;
use super::{artist, open_chat, recording};
use crate::codec::CodecRegistry;
use crate::route::{CODES, CodeTable, RouteTable};
use serde_json::json;

#[tokio::test]
async fn bidirectional_echoes_and_the_server_ends_with_ok() {
    let mut rig = open_chat(&hub()).await;
    rig.message(r#"{"name":"a","displayName":"b"}"#).await;
    assert_eq!(
        rig.json().await,
        json!({"message": {"name": "a", "displayName": "b"}})
    );
    rig.message(r#"{"name":"c","displayName":"d"}"#).await;
    rig.json().await;
    rig.end().await;
    let (status, code, reason) = rig.finish().await;
    assert_eq!(status, json!({"status": {"code": 0, "name": "OK"}}));
    assert_eq!((code, reason.as_str()), (1000, "OK"));
}

#[tokio::test]
async fn the_status_frame_has_its_keys_in_order() {
    let mut rig = open_chat(&hub()).await;
    rig.message(r#"{"name":"a","displayName":"fail:5"}"#).await;
    let text = String::from_utf8(rig.frame_in().await.payload).unwrap();
    assert!(
        text.starts_with(r#"{"status":{"code":5,"name":"NOT_FOUND"},"error":{"code":404,"message":"Failed with NOT_FOUND.","status":"NOT_FOUND","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo""#),
        "{text}"
    );
    let status: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert_eq!(status["error"]["details"][0]["domain"], DOMAIN);
    assert!(status.get("trailers").is_none());
    assert_eq!(rig.closed().await, (4005, "NOT_FOUND".to_string()));
}

#[tokio::test]
async fn client_streaming_answers_once_after_end_with_trailers() {
    let mut rig = connect(&hub());
    rig.open(upgrade("/v1/shelves/s1:upload").method("POST"))
        .await;
    for display in ["one", "trailers", "two"] {
        rig.message(&artist("ignored", display)).await;
    }
    rig.end().await;
    let reply = rig.json().await;
    assert_eq!(
        reply["message"],
        json!({"name": "shelves/s1", "displayName": "shelves/s1/one,shelves/s1/two"})
    );
    let text = String::from_utf8(rig.frame_in().await.payload).unwrap();
    assert_eq!(
        text,
        r#"{"status":{"code":0,"name":"OK"},"trailers":{"x-request-id":"r-1"}}"#
    );
    assert_eq!(rig.closed().await, (1000, "OK".to_string()));
}

#[tokio::test]
async fn a_client_streaming_handler_must_answer() {
    for (display, reason) in [
        ("noreply", "MISSING_RESPONSE"),
        ("twice", "UNEXPECTED_RESPONSE"),
    ] {
        let mut rig = connect(&hub());
        rig.open(upgrade("/v1/shelves/s1:upload").method("POST"))
            .await;
        rig.message(&artist("a", display)).await;
        // A response is held until the handler succeeds: a call that fails
        // sends the status alone, even when the first response was written.
        let (status, code, _) = rig.finish().await;
        assert_eq!(status["status"]["name"], "INTERNAL");
        assert_eq!(code, 4013);
        assert_eq!(status["error"]["details"][0]["reason"], reason);
        if display == "noreply" {
            assert_eq!(
                status["error"]["message"],
                "The handler returned no response."
            );
        }
    }
}

#[tokio::test]
async fn a_panic_after_the_101_is_internal_in_a_status_frame() {
    let mut rig = connect(&hub());
    rig.open(upgrade("/v1/shelves/s1:upload").method("POST"))
        .await;
    rig.message(&artist("a", "panic")).await;
    let (status, code, reason) = rig.finish().await;
    assert_eq!(status["status"], json!({"code": 13, "name": "INTERNAL"}));
    assert_eq!(status["error"]["message"], "Internal error.");
    assert_eq!(status["error"]["details"][0]["reason"], "GATEWAY_PANIC");
    assert!(
        !status.to_string().contains("asked to panic"),
        "the payload must not reach the client"
    );
    assert_eq!((code, reason.as_str()), (4013, "INTERNAL"));
}

#[tokio::test]
async fn server_streaming_serves_through_dispatch_stream() {
    let mut rig = connect(&hub());
    rig.open(upgrade("/v1/artists:watch?n=3")).await;
    for i in 0..3 {
        let frame = rig.json().await;
        assert_eq!(frame["message"]["name"], format!("artists/{i}"));
    }
    // `end` is optional.
    let (status, code, _) = rig.finish().await;
    assert_eq!(status["status"]["code"], 0);
    assert_eq!(code, 1000);
}

#[tokio::test]
async fn server_streaming_fails_after_messages_with_a_status_frame() {
    let mut rig = connect(&hub());
    rig.open(upgrade("/v1/artists:watch?fail=3")).await;
    rig.json().await;
    rig.json().await;
    let (status, code, reason) = rig.finish().await;
    assert_eq!(
        status["status"],
        json!({"code": 3, "name": "INVALID_ARGUMENT"})
    );
    assert_eq!(status["error"]["code"], 400);
    assert_eq!((code, reason.as_str()), (4003, "INVALID_ARGUMENT"));
}

#[tokio::test]
async fn a_message_and_one_only_is_the_request_of_a_rule_with_a_body() {
    let mut rig = connect(&hub());
    rig.open(upgrade("/v1/artists:search").method("POST")).await;
    rig.message(&artist("q", "needle")).await;
    assert_eq!(rig.json().await["message"]["displayName"], "needle");
    rig.json().await;
    let (status, ..) = rig.finish().await;
    assert_eq!(status["status"]["code"], 0);

    let mut rig = connect(&hub());
    rig.open(upgrade("/v1/artists:search?n=0").method("POST"))
        .await;
    rig.message(&artist("q", "a")).await;
    rig.message(&artist("q", "b")).await;
    let (status, code, _) = rig.finish().await;
    assert_eq!(
        status["error"]["details"][0]["reason"],
        "UNEXPECTED_MESSAGE"
    );
    assert_eq!(
        status["error"]["message"],
        "This method takes exactly one request message."
    );
    assert_eq!(code, 4003);
}

#[tokio::test]
async fn a_rule_with_a_body_needs_its_message_before_end() {
    let mut rig = connect(&hub());
    rig.open(upgrade("/v1/artists:search").method("POST")).await;
    rig.end().await;
    let (status, ..) = rig.finish().await;
    assert_eq!(status["error"]["details"][0]["reason"], "MISSING_MESSAGE");
    assert_eq!(
        status["error"]["message"],
        "The request ended without a message."
    );
}

#[tokio::test]
async fn a_rule_without_a_body_takes_no_message() {
    let mut rig = connect(&hub());
    rig.open(upgrade("/v1/artists:watch?hold=1")).await;
    rig.message("{}").await;
    // The handler started at once: its messages may come before the failure.
    let (status, ..) = loop {
        let frame = rig.json().await;
        if frame.get("status").is_some() {
            break (frame, 0, 0);
        }
    };
    assert_eq!(
        status["error"]["details"][0]["reason"],
        "UNEXPECTED_MESSAGE"
    );
    assert_eq!(
        status["error"]["message"],
        "This method takes no request message."
    );
}

#[tokio::test]
async fn a_malformed_frame_is_invalid_argument() {
    for text in [
        "not json",
        "[1]",
        "{}",
        "7",
        r#"{"message":{},"end":{}}"#,
        r#"{"message":{},"message":{}}"#,
        r#"{"status":{"code":0}}"#,
        r#"{"foo":1}"#,
        r#"{"message":{}} trailing"#,
    ] {
        let mut rig = open_chat(&hub()).await;
        rig.text(text).await;
        let (status, code, reason) = rig.finish().await;
        let error = &status["error"];
        assert_eq!(status["status"]["name"], "INVALID_ARGUMENT", "{text}");
        assert_eq!(error["details"][0]["reason"], "MALFORMED_FRAME", "{text}");
        assert_eq!(
            error["message"],
            "The frame is not a JSON object with exactly one of the keys \"message\" and \"end\"."
        );
        assert_eq!(
            error["details"][0]["metadata"]["method"],
            "music.v1.ArtistService.Chat"
        );
        assert_eq!((code, reason.as_str()), (4003, "INVALID_ARGUMENT"));
    }
}

#[tokio::test]
async fn a_frame_after_end_is_invalid_argument() {
    for second in [r#"{"message":{}}"#, r#"{"end":{}}"#] {
        let mut rig = open_chat(&hub()).await;
        rig.end().await;
        rig.text(second).await;
        let (status, ..) = rig.finish().await;
        assert_eq!(status["error"]["details"][0]["reason"], "MESSAGE_AFTER_END");
        assert_eq!(status["error"]["message"], "A frame arrived after \"end\".");
    }
}

#[tokio::test]
async fn an_undecodable_message_gets_the_error_an_http_body_gets() {
    let mut rig = open_chat(&hub()).await;
    rig.message(r#"{"nope":1}"#).await;
    let (status, ..) = rig.finish().await;
    assert_eq!(status["status"]["name"], "INVALID_ARGUMENT");
    assert!(status["error"]["details"][1]["fieldViolations"][0]["field"].is_string());
    let mut rig = open_chat(&hub()).await;
    rig.message(r#"{"name": "#).await;
    rig.text("{\"message\": 1}").await;
    let (status, ..) = rig.finish().await;
    assert_eq!(status["status"]["name"], "INVALID_ARGUMENT");
}

#[tokio::test]
async fn a_binary_message_under_json_is_1003_with_no_status() {
    let mut rig = open_chat(&hub()).await;
    rig.frame(BINARY, true, b"\x01", true).await;
    assert_eq!(rig.closed().await.0, 1003);
}

#[cfg(feature = "proto")]
#[tokio::test]
async fn the_proto_codec_is_binary_messages_and_text_end_and_status() {
    use prost::Message as _;
    let mut rig = connect(&hub());
    rig.open(chat().subprotocol("transcode.v1.proto")).await;
    let sent = super::Artist {
        name: "a".into(),
        display_name: "b".into(),
    };
    rig.frame(BINARY, true, &sent.encode_to_vec(), true).await;
    let back = rig.frame_in().await;
    assert_eq!(back.op, BINARY);
    assert_eq!(super::Artist::decode(&*back.payload).unwrap(), sent);
    rig.end().await;
    let (status, code, _) = rig.finish().await;
    assert_eq!(status["status"]["code"], 0);
    assert_eq!(code, 1000);

    // A text message with the key `message` is the wrong type for the codec.
    let mut rig = connect(&hub());
    rig.open(chat().subprotocol("transcode.v1.proto")).await;
    rig.message("{}").await;
    assert_eq!(rig.closed().await.0, 1003);
}

#[tokio::test]
async fn a_client_close_before_the_status_is_a_disconnect() {
    let (gateway, recorder) = recording();
    let mut rig = open_chat(&gateway).await;
    rig.message(r#"{"name":"a","displayName":"sleep"}"#).await;
    rig.close(1000).await;
    let (code, _) = rig.closed().await;
    assert_eq!(code, 1000, "the Close is echoed");
    assert!(rig.try_frame().await.is_none(), "and no status follows");
    tokio::task::yield_now().await;
    assert_eq!(recorder.0.lock().unwrap().completed, ["CANCELLED"]);
}

#[tokio::test]
async fn completion_runs_once_with_the_final_outcome() {
    let (gateway, recorder) = recording();
    let mut rig = open_chat(&gateway).await;
    rig.message(r#"{"name":"a","displayName":"fail:14"}"#).await;
    rig.finish().await;
    let mut rig = open_chat(&gateway).await;
    rig.end().await;
    rig.finish().await;
    tokio::task::yield_now().await;
    assert_eq!(recorder.0.lock().unwrap().completed, ["UNAVAILABLE", "OK"]);
}

#[tokio::test]
async fn each_code_closes_with_its_number_and_a_status_frame() {
    for number in 1..CODES {
        let mut rig = open_chat(&hub()).await;
        rig.message(&artist("a", &format!("fail:{number}"))).await;
        let (status, code, reason) = rig.finish().await;
        assert_eq!(status["status"]["code"], number);
        assert_eq!(code, 4000 + number as u16, "{status}");
        assert_eq!(reason, status["status"]["name"].as_str().unwrap());
        // The invariant: a status frame was sent, so the close is 1000 or the
        // mapped code, never an RFC code.
        assert!(code == 1000 || (4000..5000).contains(&code));
    }
}

#[tokio::test]
async fn an_override_moves_the_close_code_and_the_envelope_status() {
    let mut statuses: CodeTable =
        std::array::from_fn(|i| crate::error::Code::from_i32(i as i32).http_status());
    let mut closes: CodeTable = std::array::from_fn(|i| 4000 + i as u16);
    closes[0] = 1000;
    closes[14] = 4503;
    statuses[6] = 422;
    let statuses: &'static [CodeTable] = Box::leak(Box::new([statuses]));
    let closes: &'static [CodeTable] = Box::leak(Box::new([closes]));
    let gateway = crate::gateway::Gateway::builder(
        RouteTable::with_methods(ROUTES, METHODS)
            .with_statuses(statuses, true)
            .with_close_codes(closes),
        CodecRegistry::new(CODECS),
        Hub,
        DOMAIN,
    )
    .build();
    let mut rig = open_chat(&gateway).await;
    rig.message(&artist("a", "fail:14")).await;
    assert_eq!(rig.finish().await.1, 4503);
    let mut rig = open_chat(&gateway).await;
    rig.message(&artist("a", "fail:6")).await;
    let (status, code, _) = rig.finish().await;
    assert_eq!((code, status["error"]["code"].as_u64()), (4006, Some(422)));
    let _ = builder(Hub);
}

#[tokio::test]
async fn text_frames_are_text() {
    let mut rig = open_chat(&hub()).await;
    rig.message(&artist("a", "b")).await;
    assert_eq!(rig.frame_in().await.op, TEXT);
}

/// The held response of a client-streaming call is dropped when the call
/// fails in any way (protocol 6.4.6): only the status goes out.
async fn upload(display: &str, extra: Option<&str>) -> super::super::wsrig::Rig {
    let mut rig = connect(&hub());
    let mut req = upgrade("/v1/shelves/s1:upload").method("POST");
    if let Some(timeout) = extra {
        req = req.header("Grpc-Timeout", timeout);
    }
    rig.open(req).await;
    rig.message(&artist("a", display)).await;
    rig
}

async fn status_alone(rig: &mut super::super::wsrig::Rig) -> serde_json::Value {
    let (status, ..) = rig.finish().await;
    status
}

#[tokio::test]
async fn a_failed_client_streaming_call_sends_no_response() {
    let mut rig = upload("sendfail", None).await;
    let status = status_alone(&mut rig).await;
    assert_eq!(status["status"]["name"], "UNAVAILABLE");

    let mut rig = upload("sendpanic", None).await;
    let status = status_alone(&mut rig).await;
    assert_eq!(status["status"]["name"], "INTERNAL");
    assert_eq!(status["error"]["details"][0]["reason"], "GATEWAY_PANIC");

    // A response the handler wrote early, and then a frame that is not one.
    let mut rig = upload("early", None).await;
    rig.text("nonsense").await;
    let status = status_alone(&mut rig).await;
    assert_eq!(status["error"]["details"][0]["reason"], "MALFORMED_FRAME");
}

#[tokio::test(start_paused = true)]
async fn a_client_streaming_call_that_times_out_or_shuts_down_sends_no_response() {
    let mut rig = upload("sendsleep", Some("1S")).await;
    let status = status_alone(&mut rig).await;
    assert_eq!(status["status"]["name"], "DEADLINE_EXCEEDED");

    let gateway = hub();
    let mut rig = connect(&gateway);
    rig.open(upgrade("/v1/shelves/s1:upload").method("POST"))
        .await;
    rig.message(&artist("a", "sendsleep")).await;
    // The handler has the message before the gateway is told to stop.
    while gateway.websocket_calls() == 0 {
        tokio::task::yield_now().await;
    }
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    gateway.shutdown();
    let status = status_alone(&mut rig).await;
    assert_eq!(status["status"]["name"], "UNAVAILABLE");
    assert_eq!(status["error"]["details"][0]["reason"], "SHUTTING_DOWN");
}

#[tokio::test]
async fn a_successful_client_streaming_call_writes_its_response_before_the_status() {
    let mut rig = upload("early", None).await;
    rig.end().await;
    let first = rig.json().await;
    assert_eq!(first["message"]["displayName"], "early");
    let (status, code, _) = rig.finish().await;
    assert_eq!(status["status"]["code"], 0);
    assert_eq!(code, 1000);
}

#[tokio::test]
async fn a_second_response_fails_the_call_and_the_first_is_dropped() {
    let mut rig = upload("twice", None).await;
    let status = status_alone(&mut rig).await;
    assert_eq!(
        status["error"]["details"][0]["reason"],
        "UNEXPECTED_RESPONSE"
    );
}

#[tokio::test]
async fn a_panic_keeps_its_500_when_internal_is_overridden() {
    let mut statuses: CodeTable =
        std::array::from_fn(|i| crate::error::Code::from_i32(i as i32).http_status());
    let mut closes: CodeTable = std::array::from_fn(|i| 4000 + i as u16);
    statuses[13] = 502;
    closes[13] = 4513;
    let statuses: &'static [CodeTable] = Box::leak(Box::new([statuses]));
    let closes: &'static [CodeTable] = Box::leak(Box::new([closes]));
    let gateway = crate::gateway::Gateway::builder(
        RouteTable::with_methods(ROUTES, METHODS)
            .with_statuses(statuses, true)
            .with_close_codes(closes),
        CodecRegistry::new(CODECS),
        Hub,
        DOMAIN,
    )
    .build();
    let mut rig = connect(&gateway);
    rig.open(upgrade("/v1/shelves/s1:upload").method("POST"))
        .await;
    rig.message(&artist("a", "panic")).await;
    let (status, code, _) = rig.finish().await;
    assert_eq!(
        status["error"]["code"], 500,
        "the error object is the gateway's own"
    );
    assert_eq!(code, 4513, "the close code is the method's table's");
    // An ordinary INTERNAL from a handler does follow the override.
    let mut rig = open_chat(&gateway).await;
    rig.message(&artist("a", "fail:13")).await;
    assert_eq!(rig.finish().await.0["error"]["code"], 502);
}
