# link-telemetry

[Link](../link/README.md) | [telemetry](../telemetry/README.md)

Feeds the call trace events of a Link to the runtime's `telemetry` crate: one span for each call and
each publish, at each end. The design is `docs/tracing-adapters.md` section 2 of the Link repository.

`tpp-link` keeps no dependency on the telemetry crate, with the feature `trace` or without it: this
crate is the only one that has both, and `tests/tree.rs` checks `cargo tree`.

```rust
use std::sync::Arc;
use link::core::TraceMask;
use link::program::{Options, TraceSink, connect_with};
use link_telemetry::LinkTelemetry;

// `signals` is the `telemetry::Telemetry` the application hands to every runtime crate.
let sink = Arc::new(LinkTelemetry::new(signals.observer("link"), "udp", 4096));
let options = Options::new().trace(sink.clone() as Arc<dyn TraceSink>, TraceMask::DEFAULT);
let link = connect_with(transport, config, options)?;
// ... use the link; at the end:
sink.stop(); // finishes what is still open as closed
println!("events dropped: {}", sink.dropped());
```

| Link | Span | Kind |
| --- | --- | --- |
| a call, the caller's end | `link.call` | client |
| a call, the serving end | `link.serve` | server |
| an acknowledged or best-effort publish, the sender | `link.publish` | producer |
| a publish, the receiver | `link.receive` | consumer |

- **Joining the two ends.** Both spans of a call carry `link.call.key`, the caller's nonce in hex, a
  slash and the call id. Level 1 ties them by this attribute; neither is the parent of the other.
- **Moments.** Each moment (`first_out`, `retx`, `acked`, `in`, `handler_begin`, `handler_end`,
  `reply_queued`, and `reply_first_out`, `reply_acked`, `reply_in` for the REPLY) is a span event and also
  `link.t.NAME_us`, the microseconds after the span's start, from the stamps of the link; the span's
  own event time is when the worker added it, which is later.
- **Outcome.** The Link status (0 ok, 1 cancelled, 3 invalid, 4 timeout, 5 not found, 6 conflict, 12
  unsupported, 14 closed, every other one error) and its name in `link.status`.
- **Never blocking.** The sink copies the event into a bounded queue and returns. A full queue drops
  the event and counts it (`dropped()`); a worker thread builds the spans.
- **Not in a span.** The events of the ITEMS and PACKETS groups, and of a CANCEL message, are not
  folded; a stream's items are not spans.
