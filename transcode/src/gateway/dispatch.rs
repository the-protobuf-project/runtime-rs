//! What generated code implements to serve resolved calls.

use super::call::Call;
use super::duplex::Duplex;
use super::reply::Reply;
use super::stream::Stream;
use crate::error::{Code, Result};
use crate::route::MethodInfo;
use std::future::Future;

/// Serves resolved calls. Generated code implements it by matching on
/// [`Call::handler`] and calling the service.
///
/// Every method is `async`, because the service they call is: an
/// implementation may write `async fn` for any of them.
pub trait Dispatcher: Send + Sync + 'static {
    /// Serves one unary call, returning a rendered reply or the failure.
    ///
    /// The response phase runs on the reply before anything is written, so an
    /// interceptor can still change its status — and one that rejects produces
    /// an error response rather than a half-written success.
    fn dispatch(&self, call: &Call<'_>) -> impl Future<Output = Result<Reply>> + Send;

    /// Serves one server-streaming call, writing messages through `out` and
    /// returning the failure that ended it, if any.
    ///
    /// Optional: the default rejects with `UNIMPLEMENTED` rather than serving a
    /// streaming method wrongly. Because nothing has been written by then, that
    /// rejection carries its real status.
    ///
    /// The same method serves the call over WebSocket (protocol 6.4) when the
    /// `websocket` feature is on: `out` writes frames there, and
    /// [`Call::body`] is the one request message of a rule with a body.
    fn dispatch_stream(
        &self,
        call: &Call<'_>,
        out: &mut Stream<'_>,
    ) -> impl Future<Output = Result<()>> + Send {
        let _ = out;
        let err = call.error(
            Code::Unimplemented,
            "This method streams its response, which this transcoder was not built to serve.",
        );
        async move { Err(err) }
    }

    /// Serves one client-streaming or bidirectional call over WebSocket
    /// (protocol 6.4.6), reading and writing messages through `conn`.
    ///
    /// The handler starts after the `101`, so what it returns is a `status`
    /// frame rather than an HTTP status. Returning `Ok` ends the call with
    /// `OK`; a client-streaming handler must have sent its one response first.
    ///
    /// Optional: the default rejects with `UNIMPLEMENTED`. An implementation
    /// must also override [`Dispatcher::supports_websocket`], which is what is
    /// asked before the `101`.
    fn dispatch_duplex(
        &self,
        call: &Call<'_>,
        conn: &mut Duplex<'_>,
    ) -> impl Future<Output = Result<()>> + Send {
        let _ = conn;
        let err = call.error(
            Code::Unimplemented,
            "This method streams its requests, which this transcoder was not built to serve.",
        );
        async move { Err(err) }
    }

    /// Whether this dispatcher serves `method` over WebSocket (protocol 6.4.3,
    /// step 7). Asked before the `101`: a `false` is an HTTP `501`, where a
    /// failure of the handler itself could only be a `status` frame.
    ///
    /// The default is `true` for a method that streams only its response, which
    /// [`Dispatcher::dispatch_stream`] serves, and `false` for one that
    /// streams its requests. A dispatcher that implements
    /// [`Dispatcher::dispatch_duplex`] overrides this to say `true` for those
    /// methods; one that cannot serve a server-streaming method says `false`
    /// for it.
    fn supports_websocket(&self, method: &MethodInfo) -> bool {
        !method.client_stream
    }

    /// Checks what the URL binds before the `101` of a WebSocket upgrade
    /// (protocol 6.4.3, step 5): the captures, the query parameters (an
    /// unrecognised one is `400`, as [`Call::reject_unknown_query`] makes it),
    /// and, for a server-streaming rule without a body, the request message
    /// they build, validated as in 2.1.
    ///
    /// `call` carries no body: a message arrives after the `101`, and its
    /// failures are `status` frames. The metadata is what the incoming matcher
    /// built, before the interceptors ran. The default accepts everything.
    ///
    /// # Errors
    ///
    /// The failure to answer the upgrade request with, with its real status.
    fn preflight(&self, call: &Call<'_>) -> Result<()> {
        let _ = call;
        Ok(())
    }
}
