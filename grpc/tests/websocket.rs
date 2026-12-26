//! A streaming method over WebSocket, through the server: the socket reaches a real tonic
//! service in-process, behind the same interceptors as a gRPC call, on plaintext and TLS,
//! and a stop ends it with a status instead of cutting it.
//!
//! The service is the server's own `ServerReflection`, whose one method is bidirectional.

#![cfg(all(feature = "websocket", feature = "tls"))]

#[path = "common/port.rs"]
mod port;

use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use grpc::HybridServer;
use grpc::options::{Endpoint, Options, ServerEnvironment};
use port::free_port;
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::{Error, Message};
use tokio_tungstenite::{Connector, connect_async, connect_async_tls_with_config};
use tonic_reflection::pb::v1::server_reflection_client::ServerReflectionClient;
use tonic_reflection::pb::v1::server_reflection_request::MessageRequest;
use tonic_reflection::pb::v1::server_reflection_response::MessageResponse;
use tonic_reflection::pb::v1::{ServerReflectionRequest, ServerReflectionResponse};
use transcode::codec::{CodecEntry, CodecRegistry, Framing};
use transcode::error::{Code, Result};
use transcode::gateway::{Call, Dispatcher, Duplex, Gateway, Reply, WebSocketOptions};
use transcode::middleware::MethodPattern;
use transcode::route::{Capture, Match, MethodInfo, Route, RouteTable};

static PATH: &[Match] = &[Match::Literal("v1"), Match::Literal("reflect")];
static NONE: &[Capture] = &[];
static ROUTES: &[Route] = &[Route {
    method: "GET",
    segments: PATH,
    verb: "",
    captures: NONE,
    body: false,
    template: "/v1/reflect",
    handler: 0,
}];
static METHODS: &[MethodInfo] = &[MethodInfo {
    name: "ServerReflectionInfo",
    full_name: "grpc.reflection.v1.ServerReflection.ServerReflectionInfo",
    service: "grpc.reflection.v1.ServerReflection",
    pattern: MethodPattern::Custom,
    mutating: false,
    server_stream: true,
    client_stream: true,
    success: 0,
    status: 0,
}];
static CODECS: &[CodecEntry] = &[CodecEntry {
    name: "json",
    media_types: &["application/json"],
    framing: Framing::JsonArray,
    index: 0,
}];

/// Forwards `{"symbol": …}` messages to reflection, as generated dispatch would.
struct Reflect {
    client: ServerReflectionClient<grpc::Loopback>,
}

impl Dispatcher for Reflect {
    async fn dispatch(&self, call: &Call<'_>) -> Result<Reply> {
        Err(call.error(Code::Unimplemented, "Only over WebSocket."))
    }

    fn supports_websocket(&self, _: &MethodInfo) -> bool {
        true
    }

    async fn dispatch_duplex(&self, call: &Call<'_>, conn: &mut Duplex<'_>) -> Result<()> {
        let (forward, requests) = tokio::sync::mpsc::channel(1);
        let requests = tokio_stream::wrappers::ReceiverStream::new(requests);
        let mut client = self.client.clone();
        let (receiver, sender) = conn.split();
        let up = async {
            while let Some(raw) = receiver.recv().await? {
                let message: Value = serde_json::from_slice(&raw).expect("the test sends JSON");
                let symbol = message["symbol"].as_str().unwrap_or_default().to_string();
                let request = ServerReflectionRequest {
                    host: String::new(),
                    message_request: Some(MessageRequest::FileContainingSymbol(symbol)),
                };
                if forward.send(request).await.is_err() {
                    break;
                }
            }
            drop(forward);
            Ok(())
        };
        let down = async {
            let answered = call.rpc(client.server_reflection_info(call.request(requests)).await)?;
            let mut responses = answered.into_inner();
            while let Some(response) = call.rpc(responses.message().await)? {
                let found = found(&response);
                sender
                    .send_encoded(json!({ "found": found }).to_string().as_bytes())
                    .await?;
            }
            Ok(())
        };
        tokio::try_join!(up, down).map(|_| ())
    }
}

fn found(response: &ServerReflectionResponse) -> bool {
    matches!(
        response.message_response,
        Some(MessageResponse::FileDescriptorResponse(_))
    )
}

/// Rejects any call carrying `x-deny`, to prove the chain runs on the loopback.
fn deny(request: tonic::Request<()>) -> std::result::Result<tonic::Request<()>, tonic::Status> {
    if request.metadata().contains_key("x-deny") {
        return Err(tonic::Status::permission_denied("Denied."));
    }
    Ok(request)
}

fn server(http_port: u16) -> HybridServer {
    HybridServer::new(Options {
        service_name: "websocket-test".into(),
        environment: ServerEnvironment::Development,
        grpc: Endpoint::new("127.0.0.1", free_port()),
        http: Endpoint::new("127.0.0.1", http_port),
        enable_http: true,
        enable_health: true,
        ..Default::default()
    })
    .with_reflection(tonic_health::pb::FILE_DESCRIPTOR_SET)
    .with_unary_interceptor(Arc::new(deny))
    .with_gateway(|loopback| {
        Gateway::builder(
            RouteTable::with_methods(ROUTES, METHODS),
            CodecRegistry::new(CODECS),
            Reflect {
                client: ServerReflectionClient::new(loopback),
            },
            "reflect.example.com",
        )
        .websocket(WebSocketOptions {
            allowed_origins: vec!["tauri://localhost".into()],
            ..Default::default()
        })
        .build()
    })
}

type Socket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// The next text frame.
async fn next(socket: &mut Socket) -> Value {
    let frame = tokio::time::timeout(Duration::from_secs(10), socket.next())
        .await
        .expect("a frame arrives in time")
        .expect("the socket is open")
        .expect("the frame is well formed");
    serde_json::from_str(frame.to_text().expect("a text frame")).expect("a JSON frame")
}

async fn ask(socket: &mut Socket, symbol: &str) -> Value {
    let message = json!({ "message": { "symbol": symbol } }).to_string();
    socket.send(Message::text(message)).await.unwrap();
    next(socket).await
}

/// Each answer is read before the next question is sent, so a layer that waited for the
/// request stream to end would hang here.
async fn converse(socket: &mut Socket) {
    for symbol in ["grpc.health.v1.Health", "grpc.health.v1.HealthCheckRequest"] {
        let answer = ask(socket, symbol).await;
        assert_eq!(answer, json!({ "message": { "found": true } }));
    }
    socket
        .send(Message::text(json!({ "end": {} }).to_string()))
        .await
        .unwrap();
    assert_eq!(next(socket).await["status"]["name"], "OK");
    drain(socket).await;
}

/// Reads up to the server's Close, which answers it.
async fn drain(socket: &mut Socket) {
    while let Some(Ok(_)) = socket.next().await {}
}

#[tokio::test]
async fn a_bidirectional_call_reaches_grpc_through_the_loopback() {
    let port = free_port();
    let mut server = server(port);
    server.start().await.expect("the server starts");
    let url = format!("ws://127.0.0.1:{port}/v1/reflect");

    let (mut socket, _) = connect_async(&url).await.unwrap();
    converse(&mut socket).await;

    // The interceptor's refusal arrives as the call's status.
    let mut denied = url.as_str().into_client_request().unwrap();
    denied
        .headers_mut()
        .insert("grpc-metadata-x-deny", "1".parse().unwrap());
    let (mut socket, _) = connect_async(denied).await.unwrap();
    assert_eq!(
        next(&mut socket).await["status"]["name"],
        "PERMISSION_DENIED"
    );
    drain(&mut socket).await;

    server.stop().await.expect("the server stops");
}

#[tokio::test]
async fn only_an_allowed_origin_may_open_a_socket() {
    let port = free_port();
    let mut server = server(port);
    server.start().await.expect("the server starts");
    let url = format!("ws://127.0.0.1:{port}/v1/reflect");
    let from = |origin: &str| {
        let mut request = url.as_str().into_client_request().unwrap();
        request
            .headers_mut()
            .insert("origin", origin.parse().unwrap());
        connect_async(request)
    };

    let (mut socket, _) = from("tauri://localhost").await.expect("a listed origin");
    converse(&mut socket).await;
    match from("https://evil.example").await {
        Err(Error::Http(response)) => assert_eq!(response.status(), 403),
        other => panic!("another origin was not refused with 403: {other:?}"),
    }

    server.stop().await.expect("the server stops");
}

#[tokio::test]
async fn a_socket_opens_over_tls() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let certified =
        rcgen::generate_simple_self_signed(vec!["127.0.0.1".into(), "localhost".into()]).unwrap();
    let dir = std::env::temp_dir().join(format!("tpp-grpc-websocket-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let (cert, key) = (dir.join("cert.pem"), dir.join("key.pem"));
    std::fs::write(&cert, certified.cert.pem()).unwrap();
    std::fs::write(&key, certified.signing_key.serialize_pem()).unwrap();

    let port = free_port();
    let mut server = server(port).with_certificates(cert.to_string_lossy(), key.to_string_lossy());
    let started = server.start().await;
    std::fs::remove_dir_all(&dir).unwrap();
    started.expect("the server starts");

    let mut roots = rustls::RootCertStore::empty();
    roots.add(certified.cert.der().clone()).unwrap();
    let tls = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let (mut socket, _) = connect_async_tls_with_config(
        format!("wss://localhost:{port}/v1/reflect"),
        None,
        false,
        Some(Connector::Rustls(Arc::new(tls))),
    )
    .await
    .unwrap();
    converse(&mut socket).await;

    server.stop().await.expect("the server stops");
}

#[tokio::test]
async fn a_stop_ends_an_open_call_with_a_status_and_a_restart_serves_again() {
    let port = free_port();
    let mut server = server(port);
    server.start().await.expect("the server starts");
    let url = format!("ws://127.0.0.1:{port}/v1/reflect");
    let (mut socket, _) = connect_async(&url).await.unwrap();
    ask(&mut socket, "grpc.health.v1.Health").await;

    let client = async {
        let last = next(&mut socket).await;
        drain(&mut socket).await;
        last
    };
    let (stopped, last) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(server.stop(), client)
    })
    .await
    .expect("the stop does not wait for the client to finish");
    stopped.expect("the server stops");
    assert_eq!(last["status"]["name"], "UNAVAILABLE");
    assert_eq!(last["error"]["details"][0]["reason"], "SHUTTING_DOWN");

    server.start().await.expect("the server starts again");
    let (mut socket, _) = connect_async(&url).await.unwrap();
    converse(&mut socket).await;
    server.stop().await.expect("the server stops");
}

/// The client's end stays open and unread, as a sleeping laptop's does.
#[tokio::test]
async fn a_client_that_never_closes_does_not_fail_the_stop() {
    let port = free_port();
    let mut server = server(port);
    server.start().await.expect("the server starts");
    let (mut socket, _) = connect_async(format!("ws://127.0.0.1:{port}/v1/reflect"))
        .await
        .unwrap();
    ask(&mut socket, "grpc.health.v1.Health").await;

    let started = std::time::Instant::now();
    server.stop().await.expect("the server stops");
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "the stop waited {:?} for a silent client",
        started.elapsed()
    );
    drop(socket);
}
