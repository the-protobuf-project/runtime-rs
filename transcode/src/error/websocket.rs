//! Failures of a WebSocket call (protocol 6.4), before the `101` and inside an
//! open connection.
//!
//! The ones before the `101` name their own HTTP status, so a deployment's
//! overrides never move them; the ones inside a connection are carried by a
//! `status` frame, where the status the call would have had is only the
//! envelope's `code`, and so follow the overrides like any other failure.

use super::{Code, Error};
use http::{HeaderValue, StatusCode, header::HeaderName};

const UPGRADE: HeaderName = HeaderName::from_static("upgrade");
const CONNECTION: HeaderName = HeaderName::from_static("connection");
const SEC_WEBSOCKET_VERSION: HeaderName = HeaderName::from_static("sec-websocket-version");

impl Error {
    /// The error shared by every constructor below: a code, a message, and an
    /// `ErrorInfo` naming the reason and the method.
    fn websocket(code: Code, message: &str, reason: &str, domain: &str, method: &str) -> Self {
        // A connection of channels has no method of its own (6.5).
        let method = (!method.is_empty()).then(|| ("method".into(), method.into()));
        Error::new(code, message).with_error_info(reason, domain, method)
    }

    /// `400`: a unary method was reached by an upgrade request (6.4.2).
    #[must_use]
    pub fn websocket_not_supported(domain: &str, method: &str) -> Self {
        Self::websocket(
            Code::InvalidArgument,
            "This method is not served over WebSocket.",
            "WEBSOCKET_NOT_SUPPORTED",
            domain,
            method,
        )
        .with_http(StatusCode::BAD_REQUEST)
    }

    /// A client-streaming or bidirectional method reached without an upgrade
    /// (6.4.2): `426` with `Upgrade: websocket` on HTTP/1.1, where RFC 9110
    /// (15.5.22) requires that header, and `501` on HTTP/2 and HTTP/3, where a
    /// message must not carry it (RFC 9113 8.2.2). A sender of `Upgrade` also
    /// sends `Connection: Upgrade` (RFC 9110 7.8).
    #[must_use]
    pub fn upgrade_required(http1: bool, domain: &str, method: &str) -> Self {
        let err = Self::websocket(
            Code::Unimplemented,
            "This method is served over WebSocket only.",
            "UPGRADE_REQUIRED",
            domain,
            method,
        );
        if http1 {
            err.with_http(StatusCode::UPGRADE_REQUIRED)
                .with_header(UPGRADE, HeaderValue::from_static("websocket"))
                .with_header(CONNECTION, HeaderValue::from_static("Upgrade"))
        } else {
            err.with_http(StatusCode::NOT_IMPLEMENTED)
        }
    }

    /// `400`: the handshake lacks `Upgrade` in `Connection`, or has not exactly
    /// one key (not blank) and one version line (6.4.3 step 2).
    #[must_use]
    pub fn malformed_handshake(domain: &str, method: &str) -> Self {
        Self::websocket(
            Code::InvalidArgument,
            "The WebSocket handshake is malformed.",
            "MALFORMED_HANDSHAKE",
            domain,
            method,
        )
        .with_http(StatusCode::BAD_REQUEST)
    }

    /// `426`: a version other than `13`, answered with the one supported.
    #[must_use]
    pub fn unsupported_websocket_version(domain: &str, method: &str) -> Self {
        Self::websocket(
            Code::Unimplemented,
            "Only WebSocket version 13 is supported.",
            "UNSUPPORTED_WEBSOCKET_VERSION",
            domain,
            method,
        )
        .with_http(StatusCode::UPGRADE_REQUIRED)
        .with_header(UPGRADE, HeaderValue::from_static("websocket"))
        .with_header(CONNECTION, HeaderValue::from_static("Upgrade"))
        .with_header(SEC_WEBSOCKET_VERSION, HeaderValue::from_static("13"))
    }

    /// `400`: subprotocols were offered and none names a codec (6.4.4).
    #[must_use]
    pub fn subprotocol_not_supported(domain: &str, method: &str) -> Self {
        Self::websocket(
            Code::InvalidArgument,
            "None of the offered subprotocols is supported.",
            "SUBPROTOCOL_NOT_SUPPORTED",
            domain,
            method,
        )
        .with_http(StatusCode::BAD_REQUEST)
    }

    /// `400`: a bearer subprotocol that is not base64url, or a second one
    /// (6.4.11).
    #[must_use]
    pub fn malformed_bearer(domain: &str, method: &str) -> Self {
        Self::websocket(
            Code::InvalidArgument,
            "The bearer subprotocol is malformed.",
            "MALFORMED_BEARER",
            domain,
            method,
        )
        .with_http(StatusCode::BAD_REQUEST)
    }

    /// `403`: the `Origin` is neither the request's own nor allowed (6.4.11).
    #[must_use]
    pub fn origin_not_allowed(domain: &str, method: &str) -> Self {
        Self::websocket(
            Code::PermissionDenied,
            "The origin is not allowed.",
            "ORIGIN_NOT_ALLOWED",
            domain,
            method,
        )
        .with_http(StatusCode::FORBIDDEN)
    }

    /// `501`: an upgrade request to a streaming method, served by a build
    /// without the `websocket` feature.
    #[must_use]
    pub fn websocket_not_built(domain: &str, method: &str) -> Self {
        Self::websocket(
            Code::Unimplemented,
            "This gateway was built without WebSocket support.",
            "WEBSOCKET_NOT_BUILT",
            domain,
            method,
        )
        .with_http(StatusCode::NOT_IMPLEMENTED)
    }

    /// `501`: the upgrade request cannot be switched, because the connection
    /// was not served with upgrades (HTTP/2, or hyper without
    /// `with_upgrades`).
    #[must_use]
    pub fn upgrade_unavailable(domain: &str, method: &str) -> Self {
        Self::websocket(
            Code::Unimplemented,
            "This connection cannot be upgraded to WebSocket.",
            "WEBSOCKET_UNAVAILABLE",
            domain,
            method,
        )
        .with_http(StatusCode::NOT_IMPLEMENTED)
    }

    /// `503`: the gateway is shutting down and takes no new call. Inside an
    /// open connection the same error ends the call (6.4.9).
    #[must_use]
    pub fn shutting_down(domain: &str, method: &str) -> Self {
        Self::websocket(
            Code::Unavailable,
            "The server is shutting down.",
            "SHUTTING_DOWN",
            domain,
            method,
        )
    }

    /// A frame that is not a JSON object with exactly one allowed key.
    #[must_use]
    pub fn malformed_frame(domain: &str, method: &str) -> Self {
        Self::websocket(
            Code::InvalidArgument,
            "The frame is not a JSON object with exactly one of the keys \"message\" and \"end\".",
            "MALFORMED_FRAME",
            domain,
            method,
        )
    }

    /// A frame after `end`.
    #[must_use]
    pub fn message_after_end(domain: &str, method: &str) -> Self {
        Self::websocket(
            Code::InvalidArgument,
            "A frame arrived after \"end\".",
            "MESSAGE_AFTER_END",
            domain,
            method,
        )
    }

    /// A request message the method does not take: none at all, or a second
    /// one where exactly one is.
    #[must_use]
    pub fn unexpected_message(takes_one: bool, domain: &str, method: &str) -> Self {
        let message = if takes_one {
            "This method takes exactly one request message."
        } else {
            "This method takes no request message."
        };
        Self::websocket(
            Code::InvalidArgument,
            message,
            "UNEXPECTED_MESSAGE",
            domain,
            method,
        )
    }

    /// `end` before the one request message a server-streaming method takes.
    #[must_use]
    pub fn missing_message(domain: &str, method: &str) -> Self {
        Self::websocket(
            Code::InvalidArgument,
            "The request ended without a message.",
            "MISSING_MESSAGE",
            domain,
            method,
        )
    }

    /// The deadline of section 7 expired.
    #[must_use]
    pub fn deadline_expired(domain: &str, method: &str) -> Self {
        Self::websocket(
            Code::DeadlineExceeded,
            "The deadline expired.",
            "DEADLINE_EXCEEDED",
            domain,
            method,
        )
    }

    /// A client-streaming handler returned `OK` without a response message.
    #[must_use]
    pub fn missing_response(domain: &str, method: &str) -> Self {
        Self::websocket(
            Code::Internal,
            "The handler returned no response.",
            "MISSING_RESPONSE",
            domain,
            method,
        )
    }

    /// A client-streaming handler sent a second response message.
    #[must_use]
    pub fn unexpected_response(domain: &str, method: &str) -> Self {
        Self::websocket(
            Code::Internal,
            "The handler sent more than one response.",
            "UNEXPECTED_RESPONSE",
            domain,
            method,
        )
    }

    /// The client went away: its Close, its silence, or a write that could not
    /// complete (6.3).
    #[must_use]
    pub fn client_went_away(domain: &str, method: &str) -> Self {
        Self::websocket(
            Code::Cancelled,
            "The client went away.",
            "CANCELLED",
            domain,
            method,
        )
    }
}
