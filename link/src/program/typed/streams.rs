//! The caller side of the typed streams: the three shapes of the table in spec 7.7.

use std::marker::PhantomData;
use std::sync::Arc;

use crate::codec::Codec;
use crate::program::{Link, LinkError, Method, Stream};

fn bad(e: crate::codec::CodecError) -> LinkError {
    LinkError::Codec(e.to_string())
}

/// A call with one request and a stream of replies. Dropping it cancels the call.
#[must_use = "dropping a stream cancels the call: keep it until the call is done"]
pub struct ServerStream<R, C> {
    s: Stream,
    codec: Arc<C>,
    _r: PhantomData<fn() -> R>,
}

impl<R, C: Codec<R>> ServerStream<R, C> {
    /// The next reply; `None` at the end of a call that succeeded; the status of a call
    /// that failed, after the replies that arrived before it.
    pub async fn recv(&self) -> Result<Option<R>, LinkError> {
        match self.s.recv().await? {
            Some(b) => self.codec.decode(&b).map(Some).map_err(bad),
            None => Ok(None),
        }
    }

    /// Cancels the call and releases it.
    pub fn close(&self) {
        self.s.close();
    }
}

/// A call with a stream of requests and one reply. Dropping it cancels the call.
#[must_use = "dropping a stream cancels the call: keep it until the call is done"]
pub struct ClientStream<Q, R, C> {
    s: Stream,
    codec: Arc<C>,
    _t: PhantomData<fn(Q) -> R>,
}

impl<Q, R, C: Codec<Q> + Codec<R>> ClientStream<Q, R, C> {
    /// Sends the next request, waiting for credit.
    pub async fn send(&self, q: &Q) -> Result<(), LinkError> {
        let b = <C as Codec<Q>>::encode(&self.codec, q).map_err(bad)?;
        self.s.send(&b).await
    }

    /// Sends the END and waits for the single reply.
    pub async fn close_and_recv(&self) -> Result<R, LinkError> {
        self.s.close_send().await?;
        let b = self.s.result().await?;
        <C as Codec<R>>::decode(&self.codec, &b).map_err(bad)
    }

    /// Cancels the call and releases it.
    pub fn close(&self) {
        self.s.close();
    }
}

/// A call with a stream of requests and a stream of replies. `send` and `recv` may run
/// on different tasks. Dropping it cancels the call.
#[must_use = "dropping a stream cancels the call: keep it until the call is done"]
pub struct BidiStream<Q, R, C> {
    s: Stream,
    codec: Arc<C>,
    _t: PhantomData<fn(Q) -> R>,
}

impl<Q, R, C: Codec<Q> + Codec<R>> BidiStream<Q, R, C> {
    /// Sends the next request, waiting for credit.
    pub async fn send(&self, q: &Q) -> Result<(), LinkError> {
        let b = <C as Codec<Q>>::encode(&self.codec, q).map_err(bad)?;
        self.s.send(&b).await
    }

    /// Sends the END of the request stream.
    pub async fn close_send(&self) -> Result<(), LinkError> {
        self.s.close_send().await
    }

    /// The next reply; `None` at the end of a call that succeeded.
    pub async fn recv(&self) -> Result<Option<R>, LinkError> {
        match self.s.recv().await? {
            Some(b) => <C as Codec<R>>::decode(&self.codec, &b)
                .map(Some)
                .map_err(bad),
            None => Ok(None),
        }
    }

    /// Cancels the call and releases it.
    pub fn close(&self) {
        self.s.close();
    }
}

/// Sends `q` and returns the stream of replies.
pub async fn call_server_stream<Q, R, C: Codec<Q> + Codec<R>>(
    link: &dyn Link,
    method: Method,
    codec: C,
    q: &Q,
) -> Result<ServerStream<R, C>, LinkError> {
    let b = <C as Codec<Q>>::encode(&codec, q).map_err(bad)?;
    let s = link.open_stream(method, &b).await?;
    Ok(ServerStream {
        s,
        codec: Arc::new(codec),
        _r: PhantomData,
    })
}

/// Starts a call whose request is a stream.
pub async fn open_client_stream<Q, R, C: Codec<Q> + Codec<R>>(
    link: &dyn Link,
    method: Method,
    codec: C,
) -> Result<ClientStream<Q, R, C>, LinkError> {
    let s = link.open_stream(method, &[]).await?;
    Ok(ClientStream {
        s,
        codec: Arc::new(codec),
        _t: PhantomData,
    })
}

/// Starts a call whose request and reply are streams.
pub async fn open_bidi_stream<Q, R, C: Codec<Q> + Codec<R>>(
    link: &dyn Link,
    method: Method,
    codec: C,
) -> Result<BidiStream<Q, R, C>, LinkError> {
    let s = link.open_stream(method, &[]).await?;
    Ok(BidiStream {
        s,
        codec: Arc::new(codec),
        _t: PhantomData,
    })
}
