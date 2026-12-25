//! The gateway: a generated route table served as a [`tower::Service`].
//!
//! This is the Rust counterpart of the Go runtime's `transcode.New`. A
//! generated module supplies the route table, the method table, the codecs and
//! a [`Dispatcher`]; [`Gateway`] supplies everything around a call — routing,
//! binding, negotiation, the middleware phases, error rendering, and the
//! streaming rules of protocol §6.2.
//!
//! ```ignore
//! let gateway = Gateway::builder(
//!     RouteTable::with_methods(ROUTES, METHODS),
//!     CodecRegistry::new(CODECS),
//!     Dispatch::new(service),
//!     DOMAIN,
//! )
//! .layer(Recovery)
//! .layer_on(auth, Selector::Mutating)
//! .build();
//!
//! // A tower::Service<http::Request<B>>: mount it on axum, a hybrid gRPC
//! // server, or a bare hyper connection.
//! let app = axum::Router::new().fallback_service(gateway);
//! ```
//!
//! # WebSocket
//!
//! With the `websocket` feature, an upgrade request to a streaming method is
//! answered with `101` and served as protocol §6.4 says. The connection must be
//! served with upgrades enabled, as hyper's `serve_connection(..)` followed by
//! `.with_upgrades()` does (axum's `serve` does it already); without that
//! the gateway answers `501 WEBSOCKET_UNAVAILABLE` and never a `101`. Without
//! the feature a client-streaming or bidirectional method answers `426` and
//! an upgrade request `501 WEBSOCKET_NOT_BUILT`, and nothing is spawned.
//!
//! # Calling a gRPC service
//!
//! A dispatcher usually calls a tonic service in-process. [`Call::request`]
//! builds the `tonic::Request` with the forwarded metadata and what remains of
//! the deadline, and [`Call::respond`] renders the `tonic::Response` with its
//! metadata projected into headers:
//!
//! ```ignore
//! Method::GetArtist => {
//!     let request = call.request(GetArtistRequest { name: call.capture("name")?.into() });
//!     call.respond(self.client.clone().get_artist(request).await)
//! }
//! ```
//!
//! [`tower::Service`]: https://docs.rs/tower/latest/tower/trait.Service.html

mod body;
mod call;
mod dispatch;
mod duplex;
mod gate;
mod pipeline;
mod query;
mod reply;
mod status;
mod stream;
mod upgrade;
#[cfg(feature = "websocket")]
mod websocket;

#[cfg(test)]
mod tests;

pub use body::{GatewayBody, TruncatedStream};
pub use call::Call;
pub use dispatch::Dispatcher;
pub use duplex::{Duplex, Receiver, Sender};
pub use pipeline::{Gateway, GatewayBuilder};
pub use query::{PARAM_ALT, PARAM_FIELDS, PARAM_PRETTY_PRINT, Query};
pub use reply::Reply;
pub use status::{CallStatus, call_status};
pub use stream::Stream;
#[cfg(feature = "websocket")]
#[cfg_attr(docsrs, doc(cfg(feature = "websocket")))]
pub use websocket::WebSocketOptions;
