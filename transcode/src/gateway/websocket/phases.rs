//! The steps of protocol 6.4.3 that a call on a socket of its own and a call on a
//! channel take alike, so that a method behaves the same on both (6.5.3).

use super::session::Kind;
use crate::error::{Code, Error};
use crate::gateway::Dispatcher;
use crate::gateway::pipeline::Inner;
use crate::middleware::{CallCx, parse_grpc_timeout};
use crate::route::MethodInfo;

/// How the method takes requests.
pub(super) fn kind_of(has_body: bool, method: &MethodInfo) -> Kind {
    match (method.client_stream, method.server_stream, has_body) {
        (true, true, _) => Kind::Bidi,
        (true, false, _) => Kind::Client,
        (false, _, true) => Kind::OneMessage,
        (false, _, false) => Kind::NoMessage,
    }
}

/// Step 6: the middleware sees the request once. Annotators run before the
/// route hooks, so an authorizer sees the metadata a deployment added, and the
/// deadline is read from the metadata the route phase left.
pub(super) fn middleware<D: Dispatcher>(
    inner: &Inner<D>,
    cx: &mut CallCx<'_>,
) -> Result<(), Box<Error>> {
    for annotator in &inner.annotators {
        annotator.annotate(cx.route.headers, &mut cx.route.metadata);
    }
    inner.stack.on_route(&mut cx.route)?;
    cx.deadline = cx
        .route
        .metadata
        .get("grpc-timeout")
        .unwrap_or_default()
        .iter()
        .filter_map(|value| value.as_text().and_then(parse_grpc_timeout))
        .min();
    inner.stack.on_request(cx)
}

/// Step 7: the dispatcher cannot stream this method.
pub(super) fn unsupported(domain: &str, method: &MethodInfo) -> Box<Error> {
    let what = if method.client_stream {
        "requests"
    } else {
        "response"
    };
    let message =
        format!("This method streams its {what}, which this transcoder was not built to serve.");
    let err = Error::new(Code::Unimplemented, message).with_error_info(
        "UNIMPLEMENTED",
        domain,
        [("method".into(), method.full_name.into())],
    );
    Box::new(err)
}
