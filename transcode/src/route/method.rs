//! The method table: what each handler index names.

use crate::middleware::MethodPattern;

/// One method of one service, as the generator classified it.
///
/// A matched [`Route`](super::Route) carries only a handler index, because the
/// route table is a positional scan and has no use for names. Everything that
/// runs *around* a call — a tracing span, a selector, an `ErrorInfo` — needs to
/// know which method it is, and this is where it finds out.
///
/// Emitted by `protoc-gen-transcode` as a `static` slice in handler-index order, so
/// `METHODS[route.handler]` is the method a route serves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MethodInfo {
    /// The bare method name, e.g. `GetArtist`.
    pub name: &'static str,
    /// The fully-qualified method name, e.g. `music.v1.ArtistService.GetArtist`.
    pub full_name: &'static str,
    /// The fully-qualified service name, e.g. `music.v1.ArtistService`.
    pub service: &'static str,
    /// The AIP classification, which is what a selector dispatches on.
    pub pattern: MethodPattern,
    /// Whether the method changes state.
    pub mutating: bool,
    /// Whether the method streams its response. Served over HTTP (protocol 6.1)
    /// and over WebSocket (6.4).
    pub server_stream: bool,
    /// Whether the method streams its request. Such a method is served over
    /// WebSocket only (protocol 6.4): with `server_stream` too it is
    /// bidirectional, without it client streaming, and a plain HTTP request to
    /// either is refused with `426` or `501` (6.4.2).
    pub client_stream: bool,
    /// The success status override (protocol 5.2, 5.5); `0` means none.
    pub success: u16,
    /// The index of the method's table in the route table's status tables
    /// (protocol 5.5); `0` is the table of every method with none of its own.
    pub status: u8,
}

/// The number of gRPC status codes: `OK` (0) and the 16 error codes.
pub const CODES: usize = 17;

/// Maps the gRPC codes `0..=16` to a number for one set of methods: to HTTP
/// statuses (protocol 5.2), where entry `0` is the default success status, or to
/// WebSocket close codes (protocol 6.4.8), where entry `0` is `1000`. The runtime
/// reads these numbers and never `http.yaml`.
pub type CodeTable = [u16; CODES];
