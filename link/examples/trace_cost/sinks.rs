//! What each variant installs on the link: nothing, a sink that does nothing, or the ring.

#[cfg(feature = "trace")]
use std::sync::Arc;
#[cfg(feature = "trace")]
use std::time::{Duration, Instant};

use link::program::Options;

/// What a variant installs on the link.
pub fn options(variant: &str) -> Options {
    let _ = variant;
    #[cfg(feature = "trace")]
    {
        use link::core::TraceMask;
        use link::program::TraceSink;
        match variant {
            "trace_mask0" => return Options::new().trace(Arc::new(Empty) as Arc<dyn TraceSink>, 0),
            "trace_empty" => {
                return Options::new()
                    .trace(Arc::new(Empty) as Arc<dyn TraceSink>, TraceMask::DEFAULT);
            }
            "trace_ring" => {
                return Options::new()
                    .trace(Ringed::start() as Arc<dyn TraceSink>, TraceMask::DEFAULT);
            }
            _ => {}
        }
    }
    Options::new()
}

/// A sink that does nothing: the cost of the hook and its mask test.
#[cfg(feature = "trace")]
struct Empty;

#[cfg(feature = "trace")]
impl link::program::TraceSink for Empty {
    fn on_trace(&self, _: &link::core::TraceEvent, _: Instant) {}
}

/// The ring of the crate and a thread that folds what it takes with the recorder, as the adapter does.
#[cfg(feature = "trace")]
struct Ringed(Arc<link::trace::Ring>);

#[cfg(feature = "trace")]
impl Ringed {
    fn start() -> Arc<Self> {
        let ring = Arc::new(link::trace::Ring::new(4096));
        let r = ring.clone();
        std::thread::spawn(move || {
            let mut rec = link::trace::Recorder::new();
            let mut batch = Vec::with_capacity(r.capacity());
            while !r.is_closed() {
                r.take(&mut batch);
                batch.drain(..).for_each(|(e, _)| rec.on_event(&e));
                rec.take_finished();
                std::thread::sleep(Duration::from_micros(200));
            }
        });
        Arc::new(Self(ring))
    }
}

#[cfg(feature = "trace")]
impl link::program::TraceSink for Ringed {
    fn on_trace(&self, e: &link::core::TraceEvent, at: Instant) {
        self.0.push(e, at);
    }
}
