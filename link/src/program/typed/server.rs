//! The callee side of the typed streams.

use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;

use crate::codec::Codec;
use crate::error::Status;
use crate::program::{Link, LinkError, Method, Served, Stop, stream_fn};

fn bad(e: crate::codec::CodecError) -> LinkError {
    LinkError::Codec(e.to_string())
}

/// The incoming stream of a served call, typed.
pub struct Receiver<Q, C> {
    s: Arc<Served>,
    codec: Arc<C>,
    _q: PhantomData<fn() -> Q>,
}

impl<Q, C: Codec<Q>> Receiver<Q, C> {
    /// The next request and consumes it; `None` after the END. An item that does not
    /// decode is `LinkError::Codec`, which a handler's `?` turns into INVALID_ARGUMENT.
    pub async fn recv(&self) -> Result<Option<Q>, LinkError> {
        match self.s.recv().await? {
            Some(b) => self.codec.decode(&b).map(Some).map_err(bad),
            None => Ok(None),
        }
    }

    /// Resolves when the call ends before the handler returns.
    pub async fn ended(&self) -> LinkError {
        self.s.ended().await
    }
}

/// The outgoing stream of a served call, typed.
pub struct Sender<R, C> {
    s: Arc<Served>,
    codec: Arc<C>,
    _r: PhantomData<fn(R)>,
}

impl<R, C: Codec<R>> Sender<R, C> {
    /// Sends the next reply, waiting for credit.
    pub async fn send(&self, r: &R) -> Result<(), LinkError> {
        let b = self.codec.encode(r).map_err(bad)?;
        self.s.send(&b).await
    }

    /// Resolves when the call ends before the handler returns.
    pub async fn ended(&self) -> LinkError {
        self.s.ended().await
    }
}

fn halves<Q, R, C>(s: Arc<Served>, codec: Arc<C>) -> (Receiver<Q, C>, Sender<R, C>) {
    let rx = Receiver {
        s: s.clone(),
        codec: codec.clone(),
        _q: PhantomData,
    };
    (
        rx,
        Sender {
            s,
            codec,
            _r: PhantomData,
        },
    )
}

/// Serves a method with one request and a stream of replies. Returning `Ok` ends the
/// stream with status OK.
pub fn serve_server_stream<Q, R, C, F, Fut>(
    link: &dyn Link,
    method: Method,
    codec: C,
    f: F,
) -> Result<Stop, LinkError>
where
    Q: Send + 'static,
    R: Send + 'static,
    C: Codec<Q> + Codec<R>,
    F: Fn(Q, Sender<R, C>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<(), Status>> + Send + 'static,
{
    let (codec, f) = (Arc::new(codec), Arc::new(f));
    link.serve_stream(
        method,
        stream_fn(move |call: Arc<Served>| {
            let (codec, f) = (codec.clone(), f.clone());
            async move {
                let q = <C as Codec<Q>>::decode(&*codec, &call.request)
                    .map_err(|_| Status::INVALID_ARGUMENT)?;
                let (_, out) = halves::<Q, R, C>(call, codec);
                f(q, out).await.map(|()| Vec::new())
            }
        }),
    )
}

/// Serves a method with a stream of requests and one reply.
pub fn serve_client_stream<Q, R, C, F, Fut>(
    link: &dyn Link,
    method: Method,
    codec: C,
    f: F,
) -> Result<Stop, LinkError>
where
    Q: Send + 'static,
    R: Send + 'static,
    C: Codec<Q> + Codec<R>,
    F: Fn(Receiver<Q, C>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<R, Status>> + Send + 'static,
{
    let (codec, f) = (Arc::new(codec), Arc::new(f));
    link.serve_stream(
        method,
        stream_fn(move |call: Arc<Served>| {
            let (codec, f) = (codec.clone(), f.clone());
            async move {
                let (rx, _) = halves::<Q, R, C>(call, codec.clone());
                let r = f(rx).await?;
                <C as Codec<R>>::encode(&*codec, &r).map_err(|_| Status::INTERNAL)
            }
        }),
    )
}

/// Serves a method with a stream of requests and a stream of replies.
pub fn serve_bidi_stream<Q, R, C, F, Fut>(
    link: &dyn Link,
    method: Method,
    codec: C,
    f: F,
) -> Result<Stop, LinkError>
where
    Q: Send + 'static,
    R: Send + 'static,
    C: Codec<Q> + Codec<R>,
    F: Fn(Receiver<Q, C>, Sender<R, C>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<(), Status>> + Send + 'static,
{
    let (codec, f) = (Arc::new(codec), Arc::new(f));
    link.serve_stream(
        method,
        stream_fn(move |call: Arc<Served>| {
            let (codec, f) = (codec.clone(), f.clone());
            async move {
                let (rx, tx) = halves::<Q, R, C>(call, codec);
                f(rx, tx).await.map(|()| Vec::new())
            }
        }),
    )
}
