//! Routing of an upgrade request (protocol 6.4.2).
//!
//! An upgrade request is a `GET` by RFC 6455, but the binding of a streaming
//! method may name another HTTP method, so it is matched by path among the
//! streaming methods only. What follows the match is the `websocket` feature's:
//! without it the request is answered `501 WEBSOCKET_NOT_BUILT`.

use super::body::Sink;
use super::pipeline::Inner;
use crate::error::Error;
use crate::route::{CaptureError, MethodInfo, Resolution, Route};
use http::header::{self, HeaderMap, HeaderName};
use http::request::Parts;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use super::Dispatcher;

/// The tokens of every line of a list header, split on commas.
pub(super) fn tokens<'a>(
    headers: &'a HeaderMap,
    name: &HeaderName,
) -> impl Iterator<Item = &'a str> {
    headers
        .get_all(name)
        .into_iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|line| line.split(','))
        .map(|token| token.trim_matches([' ', '\t']))
        .filter(|token| !token.is_empty())
}

/// Whether the request asks for a WebSocket upgrade: `Upgrade` names it.
pub(super) fn is_upgrade(headers: &HeaderMap) -> bool {
    tokens(headers, &header::UPGRADE).any(|token| token.eq_ignore_ascii_case("websocket"))
}

/// The streaming method an upgrade request reached.
#[derive(Debug)]
#[cfg_attr(not(feature = "websocket"), allow(dead_code))]
pub(super) struct Routed {
    pub(super) method: &'static MethodInfo,
    pub(super) route: &'static Route,
    /// Decoded now, reported at step 5 so the order of failures holds.
    pub(super) captures: Result<HashMap<&'static str, String>, CaptureError>,
}

/// Step 1 of protocol 6.4.3: the streaming method a path reaches, or the error of
/// the failure and the method it concerns, when it names one.
pub(super) fn route<D: Dispatcher>(
    inner: &Inner<D>,
    path: &str,
) -> Result<Routed, (Error, Option<&'static MethodInfo>)> {
    let domain = inner.domain;
    let Some(matched) = inner.table.resolve_streaming(path) else {
        // No streaming binding: routed as an ordinary GET (6.4.2).
        return Err(match inner.table.resolve("GET", path) {
            Resolution::Matched(found) => match inner.table.method(found.route.handler) {
                Some(method) => (
                    Error::websocket_not_supported(domain, method.full_name),
                    Some(method),
                ),
                None => (
                    Error::binding_mismatch(found.route.template, domain, ""),
                    None,
                ),
            },
            Resolution::MethodNotAllowed { allow } => {
                (Error::method_not_allowed("GET", &allow, domain), None)
            }
            Resolution::NotFound => (Error::route_not_found(path, domain), None),
        });
    };
    let route = matched.route;
    let Some(method) = inner.table.method(route.handler) else {
        return Err((Error::binding_mismatch(route.template, domain, ""), None));
    };
    let captures = matched.captures().map(|found| {
        found
            .into_iter()
            .map(|(f, v)| (f, v.into_owned()))
            .collect()
    });
    Ok(Routed {
        method,
        route,
        captures,
    })
}

/// What follows the routing of an upgrade request, and what the build does with
/// it.
pub(super) async fn serve<D: Dispatcher>(
    inner: &Arc<Inner<D>>,
    parts: Parts,
    started: Instant,
    sink: &mut Sink,
) {
    let path = parts.uri.path();
    // The endpoint of channels is no method: it has its own upgrade (6.5.1).
    let channels = inner.table.channels();
    if !channels.is_empty() && path == channels {
        #[cfg(feature = "websocket")]
        return super::websocket::serve_channels(inner, parts, started, sink).await;
        #[cfg(not(feature = "websocket"))]
        {
            let _ = (parts, started);
            let err = Error::websocket_not_built(inner.domain, "");
            return inner.reject(sink, err, None).await;
        }
    }
    let routed = match route(inner, path) {
        Ok(routed) => routed,
        Err((err, method)) => return inner.reject(sink, err, method).await,
    };

    #[cfg(feature = "websocket")]
    super::websocket::serve(inner, parts, routed, started, sink).await;
    #[cfg(not(feature = "websocket"))]
    {
        let _ = (parts, started, routed.captures);
        let err = Error::websocket_not_built(inner.domain, routed.method.full_name);
        inner.reject(sink, err, Some(routed.method)).await;
    }
}
