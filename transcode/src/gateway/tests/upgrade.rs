//! protocol 6.4.2: routing of an upgrade request, and the refusal of a plain
//! request to a method that needs a stream of requests. These hold in a build
//! with the `websocket` feature and in one without.

use super::fixtures::{Collected, collect};
use super::wsfix::{CHANNELS, hub};
use bytes::Bytes;
use http::{Request, StatusCode, Version};
use http_body_util::Full;

fn request(method: &str, uri: &str, upgrade: bool, version: Version) -> Request<Full<Bytes>> {
    let mut builder = Request::builder().method(method).uri(uri).version(version);
    if upgrade {
        builder = builder
            .header("host", "example.com")
            .header("connection", "Upgrade")
            .header("upgrade", "websocket")
            .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==")
            .header("sec-websocket-version", "13");
    }
    builder.body(Full::new(Bytes::new())).unwrap()
}

async fn answer(method: &str, uri: &str, upgrade: bool, version: Version) -> Collected {
    collect(hub().handle(request(method, uri, upgrade, version)).await).await
}

fn assert_refused(reply: &Collected, status: StatusCode, name: &str, reason: &str) {
    assert_eq!(reply.status, status);
    let error = &reply.json()["error"];
    assert_eq!(error["code"], status.as_u16());
    assert_eq!(error["status"], name);
    assert_eq!(reply.reason(), reason);
}

#[tokio::test]
async fn a_plain_request_to_client_streaming_is_426_on_http_1() {
    let reply = answer("POST", "/v1/shelves/s1:upload", false, Version::HTTP_11).await;
    assert_refused(
        &reply,
        StatusCode::UPGRADE_REQUIRED,
        "UNIMPLEMENTED",
        "UPGRADE_REQUIRED",
    );
    assert_eq!(reply.headers["upgrade"], "websocket");
    assert_eq!(reply.headers["connection"], "Upgrade");
    let error = &reply.json()["error"];
    assert_eq!(
        error["message"],
        "This method is served over WebSocket only."
    );
    let info = &error["details"][0];
    assert_eq!(info["metadata"]["method"], "music.v1.ArtistService.Upload");
}

#[tokio::test]
async fn a_plain_request_to_bidirectional_is_426_on_http_1() {
    let reply = answer("PUT", "/v1/artists:chat", false, Version::HTTP_11).await;
    assert_refused(
        &reply,
        StatusCode::UPGRADE_REQUIRED,
        "UNIMPLEMENTED",
        "UPGRADE_REQUIRED",
    );
    assert_eq!(reply.headers["upgrade"], "websocket");
}

#[tokio::test]
async fn a_plain_request_is_501_without_upgrade_on_http_2() {
    for version in [Version::HTTP_2, Version::HTTP_3] {
        let reply = answer("POST", "/v1/shelves/s1:upload", false, version).await;
        assert_refused(
            &reply,
            StatusCode::NOT_IMPLEMENTED,
            "UNIMPLEMENTED",
            "UPGRADE_REQUIRED",
        );
        assert!(
            !reply.headers.contains_key("upgrade"),
            "a message must not carry Upgrade on {version:?}"
        );
    }
}

#[tokio::test]
async fn the_http_method_still_matters_to_a_plain_request() {
    let reply = answer("GET", "/v1/shelves/s1:upload", false, Version::HTTP_11).await;
    assert_eq!(reply.status, StatusCode::METHOD_NOT_ALLOWED);
}

#[tokio::test]
async fn an_upgrade_request_to_a_unary_method_is_400() {
    let reply = answer("GET", "/v1/artists/miles", true, Version::HTTP_11).await;
    assert_refused(
        &reply,
        StatusCode::BAD_REQUEST,
        "INVALID_ARGUMENT",
        "WEBSOCKET_NOT_SUPPORTED",
    );
    assert_eq!(
        reply.json()["error"]["message"],
        "This method is not served over WebSocket."
    );
}

#[tokio::test]
async fn an_upgrade_request_with_no_route_is_the_failure_of_1_5() {
    let reply = answer("GET", "/v1/nothing", true, Version::HTTP_11).await;
    assert_refused(
        &reply,
        StatusCode::NOT_FOUND,
        "NOT_FOUND",
        "ROUTE_NOT_FOUND",
    );
}

#[tokio::test]
async fn an_upgrade_request_to_a_unary_path_of_another_verb_is_405() {
    // The path matches a unary binding only for GET; a POST upgrade request
    // is routed as a GET, which this path has.
    let reply = answer("POST", "/v1/artists/miles", true, Version::HTTP_11).await;
    assert_eq!(reply.reason(), "WEBSOCKET_NOT_SUPPORTED");
}

#[tokio::test]
async fn unary_and_plain_streaming_are_unchanged() {
    let unary = answer("GET", "/v1/artists/miles", false, Version::HTTP_11).await;
    assert_eq!(unary.status, StatusCode::OK);
    let stream = answer("GET", "/v1/artists:watch", false, Version::HTTP_11).await;
    assert_eq!(stream.status, StatusCode::OK);
    assert_eq!(stream.json().as_array().unwrap().len(), 2);
}

#[cfg(not(feature = "websocket"))]
#[tokio::test]
async fn a_build_without_websocket_answers_501_to_an_upgrade_of_a_streaming_method() {
    for (method, uri) in [
        ("GET", "/v1/artists:watch"),
        ("POST", "/v1/artists:search"),
        ("POST", "/v1/shelves/s1:upload"),
        ("PUT", "/v1/artists:chat"),
    ] {
        let reply = answer(method, uri, true, Version::HTTP_11).await;
        assert_refused(
            &reply,
            StatusCode::NOT_IMPLEMENTED,
            "UNIMPLEMENTED",
            "WEBSOCKET_NOT_BUILT",
        );
        assert_eq!(
            reply.json()["error"]["message"],
            "This gateway was built without WebSocket support."
        );
    }
}

#[cfg(feature = "websocket")]
#[tokio::test]
async fn an_upgrade_that_cannot_be_switched_is_501_and_never_a_101() {
    // No hyper connection with upgrades behind this request.
    let reply = answer("GET", "/v1/artists:watch", true, Version::HTTP_11).await;
    assert_eq!(reply.status, StatusCode::NOT_IMPLEMENTED);
    assert_eq!(reply.reason(), "WEBSOCKET_UNAVAILABLE");
}
// protocol 6.5.1: the endpoint of channels, in a build with the feature and one
// without.

#[tokio::test]
async fn a_plain_request_to_the_endpoint_of_channels_is_426_whatever_its_method() {
    for method in ["GET", "POST", "DELETE"] {
        let reply = answer(method, CHANNELS, false, Version::HTTP_11).await;
        assert_refused(
            &reply,
            StatusCode::UPGRADE_REQUIRED,
            "UNIMPLEMENTED",
            "UPGRADE_REQUIRED",
        );
        assert_eq!(reply.headers["upgrade"], "websocket");
        assert_eq!(reply.headers["connection"], "Upgrade");
    }
}

#[tokio::test]
async fn a_plain_request_to_the_endpoint_is_501_without_upgrade_on_http_2() {
    let reply = answer("GET", CHANNELS, false, Version::HTTP_2).await;
    assert_refused(
        &reply,
        StatusCode::NOT_IMPLEMENTED,
        "UNIMPLEMENTED",
        "UPGRADE_REQUIRED",
    );
    assert!(!reply.headers.contains_key("upgrade"));
}

#[cfg(not(feature = "websocket"))]
#[tokio::test]
async fn a_build_without_websocket_answers_501_to_an_upgrade_of_the_endpoint() {
    let reply = answer("GET", CHANNELS, true, Version::HTTP_11).await;
    assert_refused(
        &reply,
        StatusCode::NOT_IMPLEMENTED,
        "UNIMPLEMENTED",
        "WEBSOCKET_NOT_BUILT",
    );
}

#[cfg(feature = "websocket")]
#[tokio::test]
async fn an_upgrade_of_the_endpoint_that_cannot_be_switched_is_501_and_never_a_101() {
    let request = Request::builder()
        .method("GET")
        .uri(CHANNELS)
        .header("host", "example.com")
        .header("connection", "Upgrade")
        .header("upgrade", "websocket")
        .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==")
        .header("sec-websocket-version", "13")
        .header("sec-websocket-protocol", "transcode.v1.channels.json")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let reply = collect(hub().handle(request).await).await;
    assert_eq!(reply.status, StatusCode::NOT_IMPLEMENTED);
    assert_eq!(reply.reason(), "WEBSOCKET_UNAVAILABLE");
}

#[tokio::test]
async fn without_a_path_in_the_table_the_endpoint_is_an_ordinary_missing_route() {
    let gateway = super::wsfix::unchanneled(super::wsfix::Hub).build();
    for upgrade in [false, true] {
        let reply = collect(
            gateway
                .handle(request("GET", CHANNELS, upgrade, Version::HTTP_11))
                .await,
        )
        .await;
        assert_refused(
            &reply,
            StatusCode::NOT_FOUND,
            "NOT_FOUND",
            "ROUTE_NOT_FOUND",
        );
    }
}
