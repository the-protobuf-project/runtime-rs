//! protocol 6.4.3: every failure before the `101` has its real status, no `101`
//! is sent, and the first failure is the one reported.

use super::super::wsfix::{Hub, builder, hub};
use super::super::wsrig::{Req, Resp, connect, upgrade};
use super::{Recorder, chat, recording, with_options};
use crate::error::Error;
use crate::gateway::{Call, Dispatcher, WebSocketOptions};
use crate::middleware::{Interceptor, RouteCx};

async fn answer(req: Req) -> Resp {
    connect(&hub()).http(req).await
}

fn assert_failure(resp: &Resp, status: u16, name: &str, reason: &str, message: &str) {
    assert_eq!(resp.status, status, "{resp:?}");
    assert!(
        resp.header("sec-websocket-accept").is_none(),
        "no 101 may be sent"
    );
    let error = &resp.json()["error"];
    assert_eq!(error["code"], status);
    assert_eq!(error["status"], name);
    assert_eq!(error["message"], message);
    assert_eq!(resp.reason(), reason);
    assert_eq!(
        error["details"][0]["metadata"]["method"],
        "music.v1.ArtistService.Chat"
    );
}

const MALFORMED: &str = "The WebSocket handshake is malformed.";

#[tokio::test]
async fn a_handshake_missing_a_part_is_400() {
    for req in [
        chat().without("Connection"),
        chat().replace("Connection", "keep-alive"),
        chat().without("Sec-WebSocket-Key"),
        chat().without("Sec-WebSocket-Version"),
    ] {
        let resp = answer(req).await;
        assert_failure(
            &resp,
            400,
            "INVALID_ARGUMENT",
            "MALFORMED_HANDSHAKE",
            MALFORMED,
        );
    }
}

#[tokio::test]
async fn connection_may_list_upgrade_among_others() {
    let mut rig = connect(&hub());
    let resp = rig
        .open(chat().replace("Connection", "keep-alive, Upgrade"))
        .await;
    assert_eq!(
        resp.header("sec-websocket-accept"),
        Some("s3pPLMBiTxaQ9kYGzzhZRbK+xOo=")
    );
    assert_eq!(resp.header("upgrade"), Some("websocket"));
}

#[tokio::test]
async fn another_version_is_426_naming_13() {
    let resp = answer(chat().replace("Sec-WebSocket-Version", "8")).await;
    assert_failure(
        &resp,
        426,
        "UNIMPLEMENTED",
        "UNSUPPORTED_WEBSOCKET_VERSION",
        "Only WebSocket version 13 is supported.",
    );
    assert_eq!(resp.header("upgrade"), Some("websocket"));
    assert_eq!(resp.header("sec-websocket-version"), Some("13"));
}

#[tokio::test]
async fn a_foreign_origin_is_403_and_the_own_one_is_not() {
    let resp = answer(chat().header("Origin", "https://evil.example")).await;
    assert_failure(
        &resp,
        403,
        "PERMISSION_DENIED",
        "ORIGIN_NOT_ALLOWED",
        "The origin is not allowed.",
    );
    for origin in [
        "http://example.com",
        "http://example.com:80",
        "HTTP://EXAMPLE.COM",
    ] {
        let mut rig = connect(&hub());
        rig.open(chat().header("Origin", origin)).await;
    }
    for origin in [
        "http://example.com:81",
        "https://example.com:80",
        "null",
        "example.com",
    ] {
        let resp = answer(chat().header("Origin", origin)).await;
        assert_eq!(resp.status, 403, "{origin}");
    }
    // Without Origin the request is not from a browser.
    let mut rig = connect(&hub());
    rig.open(chat()).await;
}

#[tokio::test]
async fn the_allow_list_admits_another_origin() {
    let options = WebSocketOptions {
        allowed_origins: vec!["https://app.example".into()],
        ..WebSocketOptions::default()
    };
    let gateway = with_options(options);
    connect(&gateway)
        .open(chat().header("Origin", "https://app.example"))
        .await;
    let resp = connect(&gateway)
        .http(chat().header("Origin", "https://other.example"))
        .await;
    assert_eq!(resp.status, 403);
}

#[tokio::test]
async fn the_subprotocol_is_the_codec() {
    let none = connect(&hub()).open(chat()).await;
    assert!(none.header("sec-websocket-protocol").is_none());

    for offered in [
        "transcode.v1.json",
        "other, transcode.v1.json",
        "transcode.v1.json, other",
    ] {
        let resp = connect(&hub()).open(chat().subprotocol(offered)).await;
        assert_eq!(
            resp.header("sec-websocket-protocol"),
            Some("transcode.v1.json")
        );
    }
    let two_lines = chat().subprotocol("x").subprotocol("transcode.v1.json");
    let resp = connect(&hub()).open(two_lines).await;
    assert_eq!(
        resp.header("sec-websocket-protocol"),
        Some("transcode.v1.json")
    );

    // Compared byte for byte.
    let resp = answer(chat().subprotocol("Transcode.V1.JSON")).await;
    assert_failure(
        &resp,
        400,
        "INVALID_ARGUMENT",
        "SUBPROTOCOL_NOT_SUPPORTED",
        "None of the offered subprotocols is supported.",
    );
}

#[cfg(feature = "proto")]
#[tokio::test]
async fn the_first_offered_codec_wins() {
    let resp = connect(&hub())
        .open(chat().subprotocol("x, transcode.v1.proto, transcode.v1.json"))
        .await;
    assert_eq!(
        resp.header("sec-websocket-protocol"),
        Some("transcode.v1.proto")
    );
}

#[tokio::test]
async fn no_extension_is_negotiated() {
    let req = chat().header(
        "Sec-WebSocket-Extensions",
        "permessage-deflate; client_max_window_bits",
    );
    let resp = connect(&hub()).open(req).await;
    assert!(resp.header("sec-websocket-extensions").is_none());
}

fn bearer(token: &str) -> String {
    const A: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::new();
    for chunk in token.as_bytes().chunks(3) {
        let n = chunk
            .iter()
            .enumerate()
            .fold(0u32, |n, (i, b)| n | u32::from(*b) << (16 - 8 * i));
        for i in 0..=chunk.len() {
            out.push(char::from(A[(n >> (18 - 6 * i) & 63) as usize]));
        }
    }
    format!("transcode.v1.bearer.{out}")
}

#[tokio::test]
async fn a_bearer_subprotocol_becomes_authorization_and_is_never_echoed() {
    let (gateway, recorder) = recording();
    let offered = format!("transcode.v1.json, {}", bearer("s3cret-token"));
    let resp = connect(&gateway).open(chat().subprotocol(&offered)).await;
    assert_eq!(
        resp.header("sec-websocket-protocol"),
        Some("transcode.v1.json")
    );
    let seen = recorder.0.lock().unwrap();
    assert_eq!(seen.authorization.as_deref(), Some("Bearer s3cret-token"));
    assert!(
        seen.metadata_keys
            .contains(&"grpcgateway-authorization".to_string())
    );
}

#[tokio::test]
async fn an_authorization_header_beats_the_bearer_subprotocol() {
    let (gateway, recorder) = recording();
    let offered = format!("transcode.v1.json, {}", bearer("from-subprotocol"));
    let req = chat()
        .subprotocol(&offered)
        .header("Authorization", "Bearer from-header");
    connect(&gateway).open(req).await;
    assert_eq!(
        recorder.0.lock().unwrap().authorization.as_deref(),
        Some("Bearer from-header")
    );
}

#[tokio::test]
async fn a_bad_bearer_is_400() {
    let two = format!("transcode.v1.json, {}, {}", bearer("a"), bearer("b"));
    for offered in [
        "transcode.v1.json, transcode.v1.bearer.a$b".to_string(),
        "transcode.v1.json, transcode.v1.bearer.abcde".to_string(),
        "transcode.v1.json, transcode.v1.bearer.dG9r=".to_string(),
        "transcode.v1.json, transcode.v1.bearer.".to_string(),
        two,
    ] {
        let resp = answer(chat().subprotocol(&offered)).await;
        assert_failure(
            &resp,
            400,
            "INVALID_ARGUMENT",
            "MALFORMED_BEARER",
            "The bearer subprotocol is malformed.",
        );
    }
    // The answer is the codec alone, so a bearer without one cannot be taken.
    let resp = answer(chat().subprotocol(&bearer("tok"))).await;
    assert_eq!(resp.reason(), "SUBPROTOCOL_NOT_SUPPORTED");
}

#[tokio::test]
async fn sec_websocket_and_hop_headers_never_reach_middleware() {
    let (gateway, recorder) = recording();
    let req = chat()
        .subprotocol("transcode.v1.json")
        .header("Sec-WebSocket-Extensions", "permessage-deflate")
        .header("X-Trace", "t-1");
    connect(&gateway).open(req).await;
    let seen = recorder.0.lock().unwrap();
    for name in seen.header_names.iter().chain(&seen.metadata_keys) {
        assert!(!name.starts_with("sec-websocket"), "{name}");
        assert!(
            !["connection", "upgrade"].contains(&name.as_str()),
            "{name}"
        );
    }
    assert!(seen.metadata_keys.contains(&"x-trace".to_string()));
}

#[tokio::test]
async fn what_the_url_binds_is_checked_before_the_101() {
    let resp = answer(upgrade("/v1/artists:watch?bogus=1")).await;
    assert_eq!(resp.status, 400);
    assert_eq!(resp.reason(), "UNKNOWN_QUERY_PARAMETER");
    let resp = answer(upgrade("/v1/artists:watch?$bogus=1")).await;
    assert_eq!(resp.status, 400);
    let resp = answer(upgrade("/v1/shelves/%ZZ:upload").method("POST")).await;
    assert_eq!(resp.status, 400);
    assert_eq!(resp.reason(), "MALFORMED_PATH");
}

struct Deny;

impl Interceptor for Deny {
    fn name(&self) -> &'static str {
        "deny"
    }

    fn on_route(&self, _cx: &mut RouteCx<'_>) -> crate::error::Result<()> {
        Err(Box::new(
            Error::new(crate::error::Code::Unauthenticated, "No credentials.").with_error_info(
                "UNAUTHENTICATED",
                "music.example.com",
                [],
            ),
        ))
    }
}

#[tokio::test]
async fn middleware_rejects_with_its_real_status_once_and_completes() {
    let recorder = Recorder::default();
    let gateway = builder(Hub).layer(recorder.clone()).layer(Deny).build();
    let resp = connect(&gateway).http(chat()).await;
    assert_eq!(resp.status, 401);
    assert!(resp.header("sec-websocket-accept").is_none());
    let seen = recorder.0.lock().unwrap();
    assert_eq!(seen.completed, ["UNAUTHENTICATED"], "completion runs once");
}

#[tokio::test]
async fn middleware_sees_a_call_once() {
    let (gateway, recorder) = recording();
    let mut rig = connect(&gateway);
    rig.open(chat()).await;
    rig.message(r#"{"name":"a","displayName":"b"}"#).await;
    rig.json().await;
    rig.end().await;
    rig.finish().await;
    tokio::task::yield_now().await;
    let seen = recorder.0.lock().unwrap();
    assert_eq!(seen.routes, 1);
}

/// A dispatcher that serves nothing: the default of every method.
struct Bare;

impl Dispatcher for Bare {
    async fn dispatch(&self, call: &Call<'_>) -> crate::error::Result<crate::gateway::Reply> {
        call.ok(&super::Artist::default())
    }
}

#[tokio::test]
async fn a_dispatcher_that_cannot_serve_is_501_before_the_101() {
    let gateway = builder(Bare).build();
    let resp = connect(&gateway).http(chat()).await;
    assert_eq!(resp.status, 501);
    assert_eq!(resp.json()["error"]["status"], "UNIMPLEMENTED");
    assert!(resp.header("sec-websocket-accept").is_none());
}

#[tokio::test]
async fn the_first_failure_is_the_one_reported() {
    let bad_version = chat().replace("Sec-WebSocket-Version", "8");
    let bad_origin = |r: Req| r.header("Origin", "https://evil.example");
    let bad_protocol = |r: Req| r.subprotocol("nope");
    let mut cases: Vec<(Req, u16, &str)> = vec![
        (
            bad_origin(bad_protocol(bad_version)),
            426,
            "UNSUPPORTED_WEBSOCKET_VERSION",
        ),
        (bad_origin(bad_protocol(chat())), 403, "ORIGIN_NOT_ALLOWED"),
        (
            bad_protocol(upgrade("/v1/artists:watch?bogus=1")),
            400,
            "SUBPROTOCOL_NOT_SUPPORTED",
        ),
        (
            chat()
                .without("Connection")
                .replace("Sec-WebSocket-Version", "8"),
            400,
            "MALFORMED_HANDSHAKE",
        ),
    ];
    for (req, status, reason) in cases.drain(..) {
        let resp = answer(req).await;
        assert_eq!((resp.status, resp.reason().as_str()), (status, reason));
    }
    // The URL binding comes before middleware, and middleware before the
    // dispatcher.
    let gateway = builder(Hub).layer(Deny).build();
    let resp = connect(&gateway)
        .http(upgrade("/v1/artists:watch?bogus=1"))
        .await;
    assert_eq!(resp.reason(), "UNKNOWN_QUERY_PARAMETER");
    let gateway = builder(Bare).layer(Deny).build();
    let resp = connect(&gateway).http(chat()).await;
    assert_eq!(
        resp.status, 401,
        "middleware before the dispatcher's capability"
    );
}

#[tokio::test]
async fn an_unknown_method_prefix_is_still_a_plain_404() {
    let resp = answer(upgrade("/v2/artists:chat")).await;
    assert_eq!(resp.status, 404);
}

#[tokio::test]
async fn several_origin_lines_are_refused() {
    let req = chat()
        .header("Origin", "http://example.com")
        .header("Origin", "http://example.com");
    assert_eq!(answer(req).await.status, 403);
}

#[tokio::test]
async fn an_origin_that_is_not_http_or_https_needs_the_allow_list() {
    for origin in [
        "ftp://example.com",
        "ws://example.com",
        "chrome-extension://abc",
    ] {
        assert_eq!(
            answer(chat().header("Origin", origin)).await.status,
            403,
            "{origin}"
        );
    }
    let options = WebSocketOptions {
        allowed_origins: vec!["chrome-extension://abc".into()],
        ..WebSocketOptions::default()
    };
    connect(&with_options(options))
        .open(chat().header("Origin", "chrome-extension://abc"))
        .await;
}

#[tokio::test]
async fn a_port_that_does_not_parse_is_a_mismatch() {
    for origin in [
        "http://example.com:",
        "http://example.com:abc",
        "http://example.com:99999",
    ] {
        assert_eq!(
            answer(chat().header("Origin", origin)).await.status,
            403,
            "{origin}"
        );
    }
    // Nor does a bad port in Host match itself.
    let req = chat()
        .replace("Host", "example.com:x")
        .header("Origin", "http://example.com:x");
    assert_eq!(answer(req).await.status, 403);
}

#[tokio::test]
async fn a_trailing_slash_of_an_allow_list_entry_is_ignored() {
    let options = WebSocketOptions {
        allowed_origins: vec!["https://app.example/".into()],
        ..WebSocketOptions::default()
    };
    connect(&with_options(options))
        .open(chat().header("Origin", "https://app.example"))
        .await;
}

#[tokio::test]
async fn exactly_one_key_and_one_version_line_not_blank() {
    for req in [
        chat().header("Sec-WebSocket-Key", "c2Vjb25kIGtleSBsaW5l"),
        chat().replace("Sec-WebSocket-Key", ""),
        chat().replace("Sec-WebSocket-Key", "   "),
        chat().header("Sec-WebSocket-Version", "13"),
        chat().header("Sec-WebSocket-Version", "8"),
    ] {
        let resp = answer(req).await;
        assert_failure(
            &resp,
            400,
            "INVALID_ARGUMENT",
            "MALFORMED_HANDSHAKE",
            MALFORMED,
        );
    }
}

#[tokio::test]
async fn both_426_answers_say_connection_upgrade_over_a_real_connection() {
    let resp = answer(chat().replace("Sec-WebSocket-Version", "8")).await;
    assert_eq!(resp.status, 426);
    assert_eq!(resp.header("connection"), Some("Upgrade"));
    assert_eq!(resp.header("upgrade"), Some("websocket"));

    let plain = upgrade("/v1/shelves/s1:upload")
        .method("POST")
        .without("Connection")
        .without("Upgrade")
        .without("Sec-WebSocket-Key")
        .without("Sec-WebSocket-Version");
    let resp = answer(plain).await;
    assert_eq!(resp.status, 426);
    assert_eq!(resp.reason(), "UPGRADE_REQUIRED");
    assert_eq!(resp.header("connection"), Some("Upgrade"));
    assert_eq!(resp.header("upgrade"), Some("websocket"));
}

#[tokio::test]
async fn the_route_decides_whether_a_server_stream_has_a_body() {
    // POST without a body: the handler starts at once.
    let mut rig = connect(&hub());
    rig.open(upgrade("/v1/artists:ticker").method("POST")).await;
    assert!(rig.json().await.get("message").is_some());
    // GET with a body: it waits for its one message.
    let mut rig = connect(&hub());
    rig.open(upgrade("/v1/artists:lookup")).await;
    rig.message(r#"{"name":"q","displayName":"needle"}"#).await;
    assert_eq!(rig.json().await["message"]["displayName"], "needle");
}
