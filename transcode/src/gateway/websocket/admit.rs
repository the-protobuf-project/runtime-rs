//! Before the `101` (protocol 6.4.3), and the call that starts after it.
//!
//! Every failure here is an ordinary HTTP error with its real status; the
//! first one in the order of the protocol is the one reported. Once the
//! `101` is sent the call runs in a task of its own, because the response
//! body that carried it is finished.

use super::conn::{self, Limits};
use super::handshake::{self, Handshake, Subprotocol};
use super::phases;
use super::session::{self, Kind, Setup};
use super::{Open, WebSocketOptions};
use crate::codec::CodecEntry;
use crate::error::Error;
use crate::gateway::body::{Event, Sink};
use crate::gateway::pipeline::Inner;
use crate::gateway::query::Query;
use crate::gateway::upgrade::Routed;
use crate::gateway::{Call, Dispatcher};
use crate::middleware::{CallCx, Extensions, Metadata, Outcome, RouteCx};
use bytes::Bytes;
use http::StatusCode;
use http::request::Parts;
use hyper::upgrade::OnUpgrade;
use hyper_util::rt::TokioIo;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Steps 2 to 7 of protocol 6.4.3, then the `101` and the call.
pub(in crate::gateway) async fn serve<D: Dispatcher>(
    inner: &Arc<Inner<D>>,
    mut parts: Parts,
    routed: Routed,
    started: Instant,
    sink: &mut Sink,
) {
    let Routed {
        method,
        route,
        captures,
    } = routed;
    let (domain, name) = (inner.domain, method.full_name);
    macro_rules! refuse {
        ($err:expr) => {
            return inner.reject(sink, $err, Some(method)).await
        };
    }

    if inner.ws.stopped() {
        refuse!(Error::shutting_down(domain, name));
    }
    let accept = match handshake::check(&parts.headers) {
        Ok(accept) => accept,
        Err(Handshake::Malformed) => refuse!(Error::malformed_handshake(domain, name)),
        Err(Handshake::Version) => refuse!(Error::unsupported_websocket_version(domain, name)),
    };
    if !handshake::origin_allowed(&parts.headers, &inner.ws.options().allowed_origins) {
        refuse!(Error::origin_not_allowed(domain, name));
    }
    let negotiated = match handshake::negotiate(&parts.headers, &inner.codecs) {
        Ok(negotiated) => negotiated,
        Err(Subprotocol::NotSupported) => refuse!(Error::subprotocol_not_supported(domain, name)),
        Err(Subprotocol::MalformedBearer) => refuse!(Error::malformed_bearer(domain, name)),
    };
    parts.headers = handshake::forwardable(&parts.headers, negotiated.bearer.as_deref());
    let codec = negotiated.codec;

    // 5. What the URL binds.
    let captures = match captures {
        Ok(captures) => captures,
        Err(err) => {
            refuse!(Error::malformed_path(
                err.field,
                err.kind.description(),
                domain,
                name
            ))
        }
    };
    let query = match Query::parse(parts.uri.query().unwrap_or("")) {
        Ok(query) => query,
        Err(reserved) => refuse!(Error::reserved_query_parameter(&reserved, domain, name)),
    };
    let on_upgrade = parts.extensions.remove::<OnUpgrade>();
    let mut cx = CallCx {
        route: RouteCx {
            http_method: &parts.method,
            uri: &parts.uri,
            headers: &parts.headers,
            peer: parts.extensions.get::<SocketAddr>().copied(),
            service: method.service,
            method: name,
            pattern: method.pattern,
            template: route.template,
            captures: &captures,
            metadata: Metadata::from_headers(&parts.headers, &inner.headers),
            extensions: Extensions::new(),
        },
        started,
        deadline: None,
    };
    let kind = phases::kind_of(route.body, method);
    {
        let call = Call::new(
            &cx,
            &inner.headers,
            inner.codecs.default_codec(),
            method,
            route,
            &query,
            Bytes::new(),
            Some(codec),
            codec,
            domain,
        );
        if let Err(err) = inner.dispatch.preflight(&call) {
            refuse!(*err);
        }
    }

    // 6. Middleware sees the upgrade request once.
    macro_rules! fail {
        ($err:expr) => {{
            let err = inner.fail(sink, $err, &cx, method).await;
            inner.complete(&cx, &Outcome::Failure(&err));
            return;
        }};
    }
    if let Err(err) = phases::middleware(inner, &mut cx) {
        fail!(err);
    }

    // 7. The dispatcher, and a connection that can be switched.
    if !inner.dispatch.supports_websocket(method) {
        fail!(phases::unsupported(domain, method));
    }
    let Some(on_upgrade) = on_upgrade else {
        fail!(Box::new(Error::upgrade_unavailable(domain, name)));
    };

    // The `101`; the handler starts after it.
    let head = handshake::switching(&accept, negotiated.answer);
    let CallCx {
        route: RouteCx {
            metadata,
            extensions,
            ..
        },
        started,
        deadline,
    } = cx;
    let call = Running {
        inner: Arc::clone(inner),
        parts,
        captures,
        query,
        metadata,
        extensions,
        started,
        deadline,
        method,
        route,
        codec,
        kind,
    };
    let open = Open::new(Arc::clone(inner));
    tokio::spawn(async move {
        run(call, on_upgrade).await;
        drop(open);
    });
    sink.send(Event::Head(StatusCode::SWITCHING_PROTOCOLS, head))
        .await;
}

/// Everything a call needs once the request that opened it is gone.
struct Running<D> {
    inner: Arc<Inner<D>>,
    parts: Parts,
    captures: HashMap<&'static str, String>,
    query: Query,
    metadata: Metadata,
    extensions: Extensions,
    started: Instant,
    deadline: Option<Duration>,
    method: &'static crate::route::MethodInfo,
    route: &'static crate::route::Route,
    codec: &'static CodecEntry,
    kind: Kind,
}

/// The call: wait for the connection, serve it, then complete.
async fn run<D: Dispatcher>(call: Running<D>, on_upgrade: OnUpgrade) {
    let Running {
        inner,
        parts,
        captures,
        query,
        metadata,
        extensions,
        started,
        deadline,
        method,
        route,
        codec,
        kind,
    } = call;
    let cx = CallCx {
        route: RouteCx {
            http_method: &parts.method,
            uri: &parts.uri,
            headers: &parts.headers,
            peer: parts.extensions.get::<SocketAddr>().copied(),
            service: method.service,
            method: method.full_name,
            pattern: method.pattern,
            template: route.template,
            captures: &captures,
            metadata,
            extensions,
        },
        started,
        deadline,
    };
    let Ok(upgraded) = on_upgrade.await else {
        // The `101` never reached the client: it went away.
        let err = Error::client_went_away(inner.domain, method.full_name);
        inner.complete(&cx, &Outcome::Failure(&err));
        return;
    };
    let options: &WebSocketOptions = inner.ws.options();
    let limits = Limits {
        max_message: options.max_message_bytes,
        ping: options.ping_interval,
        idle: options.idle_timeout,
        write: options.write_timeout,
        queue: (options.receive_queue, options.send_queue),
    };
    let setup = Setup {
        inner: &inner,
        cx: &cx,
        query: &query,
        method,
        route,
        codec,
        kind,
        shutdown: Some(inner.ws.watch_stop()),
        recv_queue: options.receive_queue,
        flow: None,
    };
    let report = conn::serve(TokioIo::new(upgraded), limits, |wire| {
        session::run(setup, wire)
    })
    .await;
    inner.complete(&cx, &session::outcome(&report));
}
