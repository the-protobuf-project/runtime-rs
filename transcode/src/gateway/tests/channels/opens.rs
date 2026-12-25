//! protocol 6.5.2 and 6.5.3: what an `open` may say, and what middleware sees.

use super::super::websocket::recording;
use super::super::wsfix::hub;
use super::super::wsrig::{Rig, connect, upgrade};
use super::{
    CHANNELS, CHAT, PROTOCOL, assert_refused, open, open_with, reason, say, send, start, status_of,
    until_status,
};

#[tokio::test]
async fn an_open_that_breaks_the_rules_is_refused_on_its_channel_only() {
    let mut rig = start(&hub()).await;
    let bodies = [
        r#"{}"#,
        r#"{"credit":1}"#,
        r#"{"path":"v1/artists:chat"}"#,
        r#"{"path":""}"#,
        r#"{"path":7}"#,
        r#"{"path":null}"#,
        r#"{"path":"/v1/artists:chat","credit":-1}"#,
        r#"{"path":"/v1/artists:chat","credit":2147483648}"#,
        r#"{"path":"/v1/artists:chat","credit":"1"}"#,
        r#"{"path":"/v1/artists:chat","credit":1.5}"#,
        r#"{"path":"/v1/artists:chat","credit":null}"#,
        r#"{"path":"/v1/artists:chat","metadata":[]}"#,
        r#"{"path":"/v1/artists:chat","metadata":"x"}"#,
        r#"{"path":"/v1/artists:chat","metadata":{"x-a":1}}"#,
        r#"{"path":"/v1/artists:chat","metadata":{"bad name":"x"}}"#,
        "{\"path\":\"/v1/artists:chat\",\"metadata\":{\"x-a\":\"a\x7fb\"}}",
        r#"{"path":"/v1/artists:chat","metadata":{"x-a":"1","X-A":"2"}}"#,
        r#"{"path":"/v1/artists:chat","foo":1}"#,
        r#"{"path":"/v1/artists:chat","path":"/v1/artists:chat"}"#,
        r#"{"path":"/v1/artists:chat","metadata":{},"metadata":{}}"#,
        r#"null"#,
        r#""/v1/artists:chat""#,
        r#"[]"#,
    ];
    for (i, body) in bodies.iter().enumerate() {
        let n = u32::try_from(i + 1).unwrap();
        open_with(&mut rig, n, body).await;
        let status = status_of(&mut rig, n).await;
        assert_refused(&status, 3, "INVALID_ARGUMENT", 400, "MALFORMED_FRAME");
    }
    // The connection is untouched.
    let n = u32::try_from(bodies.len() + 1).unwrap();
    open(&mut rig, n, CHAT).await;
    say(&mut rig, n, "ok").await;
    assert_eq!(rig.json().await["message"]["displayName"], "ok");
}

#[tokio::test]
async fn credit_of_zero_or_the_largest_is_allowed() {
    let mut rig = start(&hub()).await;
    for (n, credit) in [(1, 0), (2, 2_147_483_647)] {
        let body = format!(r#"{{"path":"/v1/artists:chat","credit":{credit}}}"#);
        open_with(&mut rig, n, &body).await;
        say(&mut rig, n, "hi").await;
    }
    // Channel 2 has credit, channel 1 has none.
    assert_eq!(rig.json().await["channel"], 2);
}

#[tokio::test]
async fn metadata_that_describes_the_connection_is_refused() {
    let mut rig = start(&hub()).await;
    let names = [
        "host",
        "Origin",
        "cookie",
        "forwarded",
        "x-forwarded-for",
        "X-Forwarded-Host",
        "x-forwarded-proto",
        "x-real-ip",
        "sec-websocket-key",
        "sec-fetch-site",
        "connection",
        "upgrade",
        "te",
        "transfer-encoding",
        "keep-alive",
        "proxy-authorization",
        "trailer",
    ];
    for (i, name) in names.iter().enumerate() {
        let n = u32::try_from(i + 1).unwrap();
        let body = format!(r#"{{"path":"/v1/artists:chat","metadata":{{"{name}":"x"}}}}"#);
        open_with(&mut rig, n, &body).await;
        let status = status_of(&mut rig, n).await;
        assert_refused(&status, 3, "INVALID_ARGUMENT", 400, "METADATA_NOT_ALLOWED");
        let message = status["error"]["message"].as_str().unwrap();
        assert!(message.contains(&name.to_ascii_lowercase()), "{message}");
    }
}

#[tokio::test]
async fn a_malformed_open_wins_over_a_forbidden_header_wherever_each_stands() {
    let mut rig = start(&hub()).await;
    for (n, body) in [
        (1, r#"{"path":"/x","metadata":{"host":"a"},"credit":-1}"#),
        (2, r#"{"credit":-1,"metadata":{"host":"a"},"path":"/x"}"#),
        (3, r#"{"path":"/x","metadata":{"host":"a","x-b":1}}"#),
    ] {
        open_with(&mut rig, n, body).await;
        let status = status_of(&mut rig, n).await;
        assert_eq!(reason(&status), "MALFORMED_FRAME");
    }
}

async fn echo_once(rig: &mut Rig, n: u32) {
    say(rig, n, "x").await;
    rig.json().await;
}

#[tokio::test]
async fn middleware_sees_the_upgrade_headers_with_the_metadata_laid_over_them() {
    let (gateway, recorder) = recording();
    let mut rig = connect(&gateway);
    rig.open(
        upgrade(CHANNELS)
            .subprotocol(PROTOCOL)
            .header("Authorization", "Bearer upgrade")
            .header("Cookie", "session=1")
            .header("X-Trace", "from-upgrade"),
    )
    .await;
    // The upgrade's headers, as they are.
    open(&mut rig, 1, CHAT).await;
    echo_once(&mut rig, 1).await;
    {
        let seen = recorder.0.lock().unwrap();
        assert_eq!(seen.authorization.as_deref(), Some("Bearer upgrade"));
        assert!(seen.header_names.contains(&"cookie".to_string()));
        assert!(seen.header_names.contains(&"x-trace".to_string()));
        assert!(
            !seen
                .header_names
                .iter()
                .any(|n| n.starts_with("sec-websocket"))
        );
        assert!(!seen.header_names.contains(&"connection".to_string()));
    }
    // A name in metadata replaces the header of that name, for that channel.
    open_with(
        &mut rig,
        2,
        r#"{"path":"/v1/artists:chat","metadata":{"Authorization":"Bearer channel","x-request-id":"r-7"}}"#,
    )
    .await;
    echo_once(&mut rig, 2).await;
    {
        let seen = recorder.0.lock().unwrap();
        assert_eq!(seen.routes, 2);
        assert_eq!(seen.authorization.as_deref(), Some("Bearer channel"));
        assert!(seen.header_names.contains(&"x-request-id".to_string()));
        assert!(seen.header_names.contains(&"cookie".to_string()));
    }
    // And the next channel starts from the upgrade's headers again.
    open(&mut rig, 3, CHAT).await;
    echo_once(&mut rig, 3).await;
    let seen = recorder.0.lock().unwrap();
    assert_eq!(seen.authorization.as_deref(), Some("Bearer upgrade"));
    assert!(!seen.header_names.contains(&"x-request-id".to_string()));
}

#[tokio::test]
async fn the_credit_frame_must_be_a_valid_credit() {
    let mut rig = start(&hub()).await;
    for (n, value) in [
        (1, "0"),
        (2, "-1"),
        (3, "2147483648"),
        (4, r#""3""#),
        (5, "1.5"),
        (6, "null"),
    ] {
        open(&mut rig, n, CHAT).await;
        send(&mut rig, n, "credit", value).await;
        let status = until_status(&mut rig, &[n]).await[&n]
            .last()
            .unwrap()
            .clone();
        assert_refused(&status, 3, "INVALID_ARGUMENT", 400, "MALFORMED_FRAME");
    }
}
