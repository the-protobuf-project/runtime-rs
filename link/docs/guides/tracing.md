# Tracing

See where the time of a call goes: when it started, left the sender, was acknowledged, arrived and ended. Tracing needs the feature `trace`. It is off by default. With it off, no site of the core is code, and no dependency is added. Nothing is added to the messages on the wire.

```toml
tpp-link = { path = "../runtime-rs/link", features = ["program", "memory", "trace"] }
```

Give `Options` a sink and a mask. The sink gets each event with the moment it reached the layer. `Recorder` folds the events of one end into one record for each call and each publish.

```rust
use std::sync::{Arc, Mutex};
use std::time::Duration;

use link::core::{Config, TraceEvent, TraceMask};
use link::memory::{Wire, WireOptions};
use link::program::{Method, Options, TraceSink, connect_with, from_fn};
use link::trace::Recorder;

// A sink that folds the events of one end into one record for each call.
struct Folded(Mutex<Recorder>);

impl TraceSink for Folded {
    fn on_trace(&self, event: &TraceEvent, _at: std::time::Instant) {
        self.0.lock().unwrap().on_event(event);
    }
}

const PING: Method = Method { id: 33, channel: 1, deadline: Duration::from_secs(2) };

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let wire = Wire::new(WireOptions::default());
    let config = Config { names_count: 8, ..Config::default() };
    let sink = Arc::new(Folded(Mutex::new(Recorder::new())));
    let app = connect_with(wire.a(), config.clone(), Options::new().trace(sink.clone(), TraceMask::DEFAULT))?;
    let device = connect_with(wire.b(), config, Options::new())?;
    let _ping = device.serve(PING, from_fn(|request| async move { Ok(request) }))?;

    app.wait_open().await?;
    app.call(PING, b"ping").await?;
    tokio::time::sleep(Duration::from_millis(50)).await;

    for record in sink.0.lock().unwrap().take_finished() {
        let start = record.moments[0].at_ns;
        for moment in &record.moments {
            println!("call {} {} +{} us", record.call_id, moment.code.name(), (moment.at_ns - start) / 1000);
        }
    }
    Ok(())
}
```

The output. The times change from run to run:

```text
call 1 START +0 us
call 1 FIRST_OUT +14 us
call 1 ACKED +53 us
call 1 IN +97 us
call 1 DONE +98 us
```

A `Recorder` on each end gives two records of one call. They carry the same key, `record.key()`: the nonce of the caller and the call id. Use it to join them. A call to a handler adds `IN`, `HANDLER_BEGIN`, `HANDLER_END` and `REPLY_QUEUED` on the serving end.

A mask of `0` gives no event. The groups of the mask are session, calls, items and packets. `TraceMask::DEFAULT` is the usual choice.

## Spans for telemetry

The crate [`link-telemetry`](../../../link-telemetry/README.md) of this repository gives the events to the `telemetry` crate. It makes one span for each call and each publish, at each end, and never blocks the link.

Not tried: the `link-telemetry` crate, on a collector. Its tests use the in-memory recorder of the telemetry crate.

See also: [Tracing of the link repository](https://github.com/the-protobuf-project/link/blob/main/docs/guides/tracing.md).
