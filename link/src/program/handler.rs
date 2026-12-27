//! What serves a method.

use std::future::Future;
use std::sync::Arc;

use async_trait::async_trait;

use crate::error::Status;

/// Answers the calls of one method. The core hands a request over at once; the
/// handler runs on its own task, and what it returns becomes the reply.
#[async_trait]
pub trait Handler: Send + Sync + 'static {
    /// Handles one request. `Ok` is the reply payload with status OK; `Err` ends the
    /// call with that status and no payload.
    async fn handle(&self, request: Vec<u8>) -> Result<Vec<u8>, Status>;
}

struct FromFn<F>(F);

#[async_trait]
impl<F, Fut> Handler for FromFn<F>
where
    F: Fn(Vec<u8>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Vec<u8>, Status>> + Send + 'static,
{
    async fn handle(&self, request: Vec<u8>) -> Result<Vec<u8>, Status> {
        (self.0)(request).await
    }
}

/// A handler from an async function or closure of the request.
pub fn from_fn<F, Fut>(f: F) -> Arc<dyn Handler>
where
    F: Fn(Vec<u8>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Vec<u8>, Status>> + Send + 'static,
{
    Arc::new(FromFn(f))
}
