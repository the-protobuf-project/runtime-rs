//! protocol 6.5.1: the endpoint, its upgrade, the subprotocol, and what a plain
//! request to it gets.

use super::super::websocket::{Recorder, recording, with_options};
use super::super::wsfix::{Hub, hub, unchanneled};
use super::super::wsrig::{BINARY, Req, Resp, connect, upgrade};
use super::{CHANNELS, CHAT, PROTOCOL, endpoint, open, say, start, status_of};
use crate::gateway::WebSocketOptions;

async fn answer(req: Req) -> Resp {
    connect(&hub()).http(req).await
}

fn assert_failure(resp: &Resp, status: u16, name: &str, reason: &str) {
    assert_eq!(resp.status, status, "{resp:?}");
    assert!(resp.header("sec-websocket-accept").is_none(), "no 101");
    let error = &resp.json()["error"];
    assert_eq!(error["code"], status);
    assert_eq!(error["status"], name);
    assert_eq!(resp.reason(), reason);
    // The endpoint is no method, so the failure names none.
    assert!(error["details"][0]["metadata"].is_null(), "{error}");
}

#[tokio::test]
async fn the_upgrade_answers_the_channels_subprotocol_and_no_extensions() {
    let mut rig = connect(&hub());
    let resp = rig
        .open(endpoint().header("Sec-WebSocket-Extensions", "permessage-deflate"))
        .await;
    assert_eq!(resp.header("sec-websocket-protocol"), Some(PROTOCOL));
    assert!(resp.header("sec-websocket-extensions").is_none());
    assert_eq!(
        resp.header("sec-websocket-accept"),
        Some("s3pPLMBiTxaQ9kYGzzhZRbK+xOo=")
    );
}

#[tokio::test]
async fn only_the_channels_subprotocol_is_answered_among_others() {
    let mut rig = connect(&hub());
    let resp = rig
        .open(upgrade(CHANNELS).subprotocol(&format!("transcode.v1.json, {PROTOCOL}")))
        .await;
    assert_eq!(resp.header("sec-websocket-protocol"), Some(PROTOCOL));
}

#[tokio::test]
async fn the_channels_subprotocol_must_be_offered() {
    for req in [
        upgrade(CHANNELS),
        upgrade(CHANNELS).subprotocol("transcode.v1.json"),
        upgrade(CHANNELS).subprotocol("transcode.v1.proto"),
        upgrade(CHANNELS).subprotocol("transcode.v1.channels"),
        upgrade(CHANNELS).subprotocol("transcode.v1.bearer.dG9rZW4"),
    ] {
        let resp = answer(req).await;
        assert_failure(&resp, 400, "INVALID_ARGUMENT", "SUBPROTOCOL_NOT_SUPPORTED");
    }
}

#[tokio::test]
async fn a_bad_bearer_is_400_and_a_good_one_is_not_echoed() {
    for offered in [
        format!("{PROTOCOL}, transcode.v1.bearer.***"),
        format!("{PROTOCOL}, transcode.v1.bearer.dG9r, transcode.v1.bearer.dG9r"),
    ] {
        let resp = answer(upgrade(CHANNELS).subprotocol(&offered)).await;
        assert_failure(&resp, 400, "INVALID_ARGUMENT", "MALFORMED_BEARER");
    }
    let mut rig = connect(&hub());
    let resp = rig
        .open(upgrade(CHANNELS).subprotocol(&format!("{PROTOCOL}, transcode.v1.bearer.dG9r")))
        .await;
    assert_eq!(resp.header("sec-websocket-protocol"), Some(PROTOCOL));
}

#[tokio::test]
async fn the_bearer_is_the_authorization_of_each_channel() {
    let (gateway, recorder) = recording();
    let mut rig = connect(&gateway);
    rig.open(upgrade(CHANNELS).subprotocol(&format!("{PROTOCOL}, transcode.v1.bearer.dG9rZW4")))
        .await;
    open(&mut rig, 1, CHAT).await;
    say(&mut rig, 1, "hi").await;
    rig.json().await;
    let seen = recorder.0.lock().unwrap();
    assert_eq!(seen.authorization.as_deref(), Some("Bearer token"));
    assert!(
        !seen
            .header_names
            .iter()
            .any(|n| n.starts_with("sec-websocket"))
    );
}

#[tokio::test]
async fn the_handshake_and_the_origin_fail_before_the_101() {
    let resp = answer(endpoint().without("Sec-WebSocket-Key")).await;
    assert_failure(&resp, 400, "INVALID_ARGUMENT", "MALFORMED_HANDSHAKE");
    let resp = answer(endpoint().replace("Sec-WebSocket-Version", "8")).await;
    assert_failure(&resp, 426, "UNIMPLEMENTED", "UNSUPPORTED_WEBSOCKET_VERSION");
    assert_eq!(resp.header("sec-websocket-version"), Some("13"));
    let resp = answer(endpoint().header("Origin", "https://evil.example")).await;
    assert_failure(&resp, 403, "PERMISSION_DENIED", "ORIGIN_NOT_ALLOWED");
    // The first failure is the one reported: the handshake before the origin
    // before the subprotocol.
    let resp = answer(
        upgrade(CHANNELS)
            .without("Sec-WebSocket-Key")
            .header("Origin", "https://evil.example"),
    )
    .await;
    assert_eq!(resp.reason(), "MALFORMED_HANDSHAKE");
    let resp = answer(upgrade(CHANNELS).header("Origin", "https://evil.example")).await;
    assert_eq!(resp.reason(), "ORIGIN_NOT_ALLOWED");
    let options = WebSocketOptions {
        allowed_origins: vec!["https://app.example".into()],
        ..Default::default()
    };
    let mut rig = connect(&with_options(options));
    rig.open(endpoint().header("Origin", "https://app.example"))
        .await;
}

#[tokio::test]
async fn a_plain_request_to_the_endpoint_is_426_whatever_its_method() {
    for method in ["GET", "POST", "PUT", "PATCH", "DELETE"] {
        let resp = answer(
            upgrade(CHANNELS)
                .method(method)
                .without("Upgrade")
                .without("Connection"),
        )
        .await;
        assert_failure(&resp, 426, "UNIMPLEMENTED", "UPGRADE_REQUIRED");
        assert_eq!(resp.header("upgrade"), Some("websocket"));
        assert_eq!(resp.header("connection"), Some("Upgrade"));
    }
}

#[tokio::test]
async fn without_a_path_in_the_table_the_endpoint_does_not_exist() {
    let gateway = unchanneled(Hub).build();
    let resp = connect(&gateway).http(endpoint()).await;
    assert_eq!(
        (resp.status, resp.reason().as_str()),
        (404, "ROUTE_NOT_FOUND")
    );
    let plain = upgrade(CHANNELS).without("Upgrade").without("Connection");
    let resp = connect(&gateway).http(plain).await;
    assert_eq!(
        (resp.status, resp.reason().as_str()),
        (404, "ROUTE_NOT_FOUND")
    );
}

#[tokio::test]
async fn the_endpoint_runs_no_middleware_and_counts_as_one_open_call() {
    let (gateway, recorder) = recording();
    let mut rig = start(&gateway).await;
    assert_eq!(recorder.0.lock().unwrap().routes, 0);
    assert_eq!(gateway.websocket_calls(), 1);
    open(&mut rig, 1, CHAT).await;
    say(&mut rig, 1, "hi").await;
    rig.json().await;
    assert_eq!(recorder.0.lock().unwrap().routes, 1);
    drop(rig);
    gateway.websocket_closed().await;
    assert_eq!(gateway.websocket_calls(), 0);
}

#[tokio::test]
async fn a_binary_message_closes_with_1003_and_cancels_the_calls() {
    let (gateway, recorder): (_, Recorder) = recording();
    let mut rig = start(&gateway).await;
    open(&mut rig, 1, CHAT).await;
    say(&mut rig, 1, "hi").await;
    rig.json().await;
    rig.frame(BINARY, true, b"\x01", true).await;
    assert_eq!(rig.closed().await.0, 1003);
    rig.close(1003).await;
    gateway.websocket_closed().await;
    assert_eq!(recorder.0.lock().unwrap().completed, ["CANCELLED"]);
}

#[tokio::test]
async fn a_shut_down_gateway_refuses_the_upgrade() {
    let gateway = hub();
    gateway.shutdown();
    let resp = connect(&gateway).http(endpoint()).await;
    assert_eq!(
        (resp.status, resp.reason().as_str()),
        (503, "SHUTTING_DOWN")
    );
}

#[tokio::test]
async fn a_unary_method_is_refused_on_its_channel_only() {
    let mut rig = start(&hub()).await;
    open(&mut rig, 1, "/v1/artists/miles").await;
    let status = status_of(&mut rig, 1).await;
    super::assert_refused(
        &status,
        3,
        "INVALID_ARGUMENT",
        400,
        "WEBSOCKET_NOT_SUPPORTED",
    );
    open(&mut rig, 2, "/nowhere").await;
    let status = status_of(&mut rig, 2).await;
    super::assert_refused(&status, 5, "NOT_FOUND", 404, "ROUTE_NOT_FOUND");
    // The connection is untouched.
    open(&mut rig, 3, CHAT).await;
    say(&mut rig, 3, "still here").await;
    assert_eq!(rig.json().await["message"]["displayName"], "still here");
}
