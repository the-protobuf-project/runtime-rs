//! A streaming API in the form `protoc-gen-transcode` emits, and a dispatcher that
//! serves each kind of streaming method from memory.

use super::fixtures::{Artist, DOMAIN};
use crate::codec::{CodecEntry, CodecRegistry, Framing};
use crate::error::{Code, Result};
use crate::gateway::{Call, Dispatcher, Duplex, Gateway, GatewayBuilder, Reply, Stream};
use crate::middleware::MethodPattern;
use crate::route::{Capture, Match, MethodInfo, Route, RouteTable};

pub const GET: usize = 0;
pub const WATCH: usize = 1;
pub const SEARCH: usize = 2;
pub const UPLOAD: usize = 3;
pub const CHAT: usize = 4;

static ARTISTS: &[Match] = &[Match::Literal("v1"), Match::Literal("artists")];
static ARTIST: &[Match] = &[
    Match::Literal("v1"),
    Match::Literal("artists"),
    Match::Single,
];
static SHELF: &[Match] = &[
    Match::Literal("v1"),
    Match::Literal("shelves"),
    Match::Single,
];
static NONE: &[Capture] = &[];
static NAME: &[Capture] = &[Capture {
    field: &["name"],
    json: "name",
    start: 1,
    end: 3,
}];
static PARENT: &[Capture] = &[Capture {
    field: &["parent"],
    json: "parent",
    start: 1,
    end: 3,
}];

const fn route(
    method: &'static str,
    segments: &'static [Match],
    verb: &'static str,
    captures: &'static [Capture],
    template: &'static str,
    body: bool,
    handler: usize,
) -> Route {
    Route {
        method,
        segments,
        verb,
        captures,
        template,
        body,
        handler,
    }
}

pub static ROUTES: &[Route] = &[
    route(
        "GET",
        ARTISTS,
        "watch",
        NONE,
        "/v1/artists:watch",
        false,
        WATCH,
    ),
    route(
        "POST",
        ARTISTS,
        "search",
        NONE,
        "/v1/artists:search",
        true,
        SEARCH,
    ),
    route("PUT", ARTISTS, "chat", NONE, "/v1/artists:chat", true, CHAT),
    // The body decides, not the HTTP method.
    route(
        "POST",
        ARTISTS,
        "ticker",
        NONE,
        "/v1/artists:ticker",
        false,
        WATCH,
    ),
    route(
        "GET",
        ARTISTS,
        "lookup",
        NONE,
        "/v1/artists:lookup",
        true,
        SEARCH,
    ),
    route(
        "POST",
        SHELF,
        "upload",
        PARENT,
        "/v1/{parent=shelves/*}:upload",
        true,
        UPLOAD,
    ),
    route("GET", ARTIST, "", NAME, "/v1/{name=artists/*}", false, GET),
    // The body decides, not the HTTP method.
    route(
        "POST",
        ARTISTS,
        "ticker",
        NONE,
        "/v1/artists:ticker",
        false,
        WATCH,
    ),
    route(
        "GET",
        ARTISTS,
        "lookup",
        NONE,
        "/v1/artists:lookup",
        true,
        SEARCH,
    ),
];

const fn method(
    name: &'static str,
    full: &'static str,
    client: bool,
    server: bool,
    status: u8,
) -> MethodInfo {
    MethodInfo {
        name,
        full_name: full,
        service: "music.v1.ArtistService",
        pattern: MethodPattern::Custom,
        mutating: false,
        server_stream: server,
        client_stream: client,
        success: 0,
        status,
    }
}

pub static METHODS: &[MethodInfo] = &[
    method(
        "GetArtist",
        "music.v1.ArtistService.GetArtist",
        false,
        false,
        0,
    ),
    method("Watch", "music.v1.ArtistService.Watch", false, true, 0),
    method("Search", "music.v1.ArtistService.Search", false, true, 0),
    method("Upload", "music.v1.ArtistService.Upload", true, false, 0),
    method("Chat", "music.v1.ArtistService.Chat", true, true, 0),
];

pub static CODECS: &[CodecEntry] = &[
    CodecEntry {
        name: "json",
        media_types: &["application/json"],
        framing: Framing::JsonArray,
        index: 0,
    },
    #[cfg(feature = "proto")]
    CodecEntry {
        name: "proto",
        media_types: &["application/x-protobuf"],
        framing: Framing::LengthPrefixed,
        index: 1,
    },
];

/// Serves the API: `?fail=N` fails with that code number, `?n=N` sets how many
/// messages a stream writes, and `?hold` keeps it open afterwards.
#[derive(Debug, Default)]
pub struct Hub;

fn artist(name: &str, display: &str) -> Artist {
    Artist {
        name: name.into(),
        display_name: display.into(),
    }
}

/// The error a number names, as a handler would return it.
fn failure(call: &Call<'_>, number: i32) -> Box<crate::error::Error> {
    let code = Code::from_i32(number);
    call.error(code, format!("Failed with {}.", code.as_str()))
}

impl Dispatcher for Hub {
    async fn dispatch(&self, call: &Call<'_>) -> Result<Reply> {
        call.ok(&artist(call.capture("name")?, "Unary"))
    }

    async fn dispatch_stream(&self, call: &Call<'_>, out: &mut Stream<'_>) -> Result<()> {
        let n: usize = call
            .query
            .get("n")
            .and_then(|v| v.parse().ok())
            .unwrap_or(2);
        let seed = if call.handler() == SEARCH {
            call.decode::<Artist>()?.display_name
        } else {
            String::from("watch")
        };
        for i in 0..n {
            out.send(&artist(&format!("artists/{i}"), &seed)).await?;
        }
        if call.query.has("hold") {
            std::future::pending::<()>().await;
        }
        match call.query.get("fail").and_then(|v| v.parse().ok()) {
            Some(number) => Err(failure(call, number)),
            None => Ok(()),
        }
    }

    async fn dispatch_duplex(&self, call: &Call<'_>, conn: &mut Duplex<'_>) -> Result<()> {
        if call.handler() == UPLOAD {
            // Each message is a whole request: the capture is set on each.
            let parent = call.capture("parent")?.to_string();
            let mut joined = Vec::new();
            let mut answered = false;
            while let Some(mut message) = conn.recv_message::<Artist>().await? {
                message.name.clone_from(&parent);
                match message.display_name.as_str() {
                    "panic" => panic!("asked to panic"),
                    "noreply" => return Ok(()),
                    "twice" => {
                        conn.send(&message).await?;
                        conn.send(&message).await?;
                    }
                    "sleep" => std::future::pending::<()>().await,
                    // The response is sent, and then the call goes wrong.
                    "sendfail" => {
                        conn.send(&message).await?;
                        return Err(failure(call, 14));
                    }
                    "sendpanic" => {
                        conn.send(&message).await?;
                        panic!("asked to panic");
                    }
                    "sendsleep" => {
                        conn.send(&message).await?;
                        std::future::pending::<()>().await;
                    }
                    "early" => {
                        conn.send(&message).await?;
                        answered = true;
                    }
                    "trailers" => {
                        conn.trailers().append("x-request-id", "r-1");
                    }
                    other if other.starts_with("fail:") => {
                        return Err(failure(call, other[5..].parse().unwrap_or(2)));
                    }
                    other => joined.push(format!("{}/{other}", message.name)),
                }
            }
            if answered {
                return Ok(());
            }
            return conn.send(&artist(&parent, &joined.join(","))).await;
        }
        let (rx, tx) = conn.split();
        while let Some(message) = rx.recv_message::<Artist>().await? {
            match message.display_name.as_str() {
                "sleep" => std::future::pending::<()>().await,
                other if other.starts_with("fail:") => {
                    return Err(failure(call, other[5..].parse().unwrap_or(2)));
                }
                other if other.starts_with("flood:") => {
                    let big = "x".repeat(1024);
                    for _ in 0..other[6..].parse().unwrap_or(0) {
                        tx.send(&artist("flood", &big)).await?;
                    }
                }
                _ => tx.send(&message).await?,
            }
        }
        Ok(())
    }

    fn supports_websocket(&self, _method: &MethodInfo) -> bool {
        true
    }

    fn preflight(&self, call: &Call<'_>) -> Result<()> {
        call.reject_unknown_query(&["n", "fail", "hold"])
    }
}

/// The path of the endpoint of channels (protocol 6.5.1).
pub const CHANNELS: &str = "/v1/channels";

/// The API with its endpoint of channels switched on.
pub fn builder<D: Dispatcher>(dispatch: D) -> GatewayBuilder<D> {
    Gateway::builder(
        RouteTable::with_methods(ROUTES, METHODS).with_channels(CHANNELS),
        CodecRegistry::new(CODECS),
        dispatch,
        DOMAIN,
    )
}

/// The same API without it: the default.
pub fn unchanneled<D: Dispatcher>(dispatch: D) -> GatewayBuilder<D> {
    Gateway::builder(
        RouteTable::with_methods(ROUTES, METHODS),
        CodecRegistry::new(CODECS),
        dispatch,
        DOMAIN,
    )
}

pub fn hub() -> Gateway<Hub> {
    builder(Hub).build()
}
