//! Typed publish, subscribe, call and serve.

use std::future::Future;
use std::sync::Arc;

use crate::codec::Codec;
use crate::error::Status;
use crate::program::{Delivery, Link, LinkError, Method, Stop, Subscription, Topic, from_fn};

/// A message that came in, decoded.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Typed<T> {
    /// The channel it came on.
    pub channel: usize,
    /// The topic id.
    pub id: u32,
    /// Whether the sender asked for an acknowledgement.
    pub acknowledged: bool,
    /// The value.
    pub value: T,
}

/// A subscription that decodes what it gets.
#[must_use = "dropping a subscription unsubscribes: keep it and read it"]
pub struct TypedSubscription<T, C> {
    sub: Subscription,
    codec: C,
    dropped: u64,
    _t: std::marker::PhantomData<fn() -> T>,
}

impl<T, C: Codec<T>> TypedSubscription<T, C> {
    /// The next message that decodes, or `None` when the link closes. A payload that does
    /// not decode is skipped and counted in [`TypedSubscription::dropped`].
    pub async fn next(&mut self) -> Option<Typed<T>> {
        loop {
            let Delivery {
                channel,
                id,
                acknowledged,
                payload,
            } = self.sub.next().await?;
            match self.codec.decode(&payload) {
                Ok(value) => {
                    return Some(Typed {
                        channel,
                        id,
                        acknowledged,
                        value,
                    });
                }
                Err(_) => self.dropped += 1,
            }
        }
    }

    /// How many payloads this subscription dropped because they did not decode.
    pub fn dropped(&self) -> u64 {
        self.dropped
    }
}

/// Encodes `value` and publishes it.
pub async fn publish_typed<T, C: Codec<T>>(
    link: &dyn Link,
    topic: Topic,
    codec: &C,
    value: &T,
) -> Result<(), LinkError> {
    let bytes = codec
        .encode(value)
        .map_err(|e| LinkError::Codec(e.to_string()))?;
    link.publish(topic, &bytes).await
}

/// Listens to a topic and decodes each message with `codec`.
pub fn subscribe_typed<T, C: Codec<T>>(
    link: &dyn Link,
    topic: Topic,
    codec: C,
) -> Result<TypedSubscription<T, C>, LinkError> {
    Ok(TypedSubscription {
        sub: link.subscribe(topic)?,
        codec,
        dropped: 0,
        _t: std::marker::PhantomData,
    })
}

/// Encodes `request`, calls the method and decodes the reply. A reply that does not
/// decode is `LinkError::Codec`: the call itself completed.
pub async fn call_typed<Q, R, C: Codec<Q> + Codec<R>>(
    link: &dyn Link,
    method: Method,
    codec: &C,
    request: &Q,
) -> Result<R, LinkError> {
    let bytes =
        <C as Codec<Q>>::encode(codec, request).map_err(|e| LinkError::Codec(e.to_string()))?;
    let reply = link.call(method, &bytes).await?;
    <C as Codec<R>>::decode(codec, &reply).map_err(|e| LinkError::Codec(e.to_string()))
}

/// Serves a method with a function of the decoded request. A request that does not decode
/// is answered INVALID_ARGUMENT; a reply that does not encode, INTERNAL.
pub fn serve_typed<Q, R, C, F, Fut>(
    link: &dyn Link,
    method: Method,
    codec: C,
    f: F,
) -> Result<Stop, LinkError>
where
    Q: Send + 'static,
    R: Send + 'static,
    C: Codec<Q> + Codec<R>,
    F: Fn(Q) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<R, Status>> + Send + 'static,
{
    let (codec, f) = (Arc::new(codec), Arc::new(f));
    link.serve(
        method,
        from_fn(move |bytes: Vec<u8>| {
            let (codec, f) = (codec.clone(), f.clone());
            async move {
                let q = <C as Codec<Q>>::decode(&*codec, &bytes)
                    .map_err(|_| Status::INVALID_ARGUMENT)?;
                let r = f(q).await?;
                <C as Codec<R>>::encode(&*codec, &r).map_err(|_| Status::INTERNAL)
            }
        }),
    )
}
