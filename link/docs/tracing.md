# Call tracing

Level 1 of the design in the Link repository (`docs/tracing.md` and the files beside it): a stream of
typed events from the core, enough to put the two ends of a call on one time line. It is a cargo
feature, off by default.

```toml
tpp-link = { version = "0.1", features = ["trace"] }
```

- **Off, it is not there.** Without the feature no site of the core is code and no field exists:
  `tools/check_trace_off.sh` builds `examples/trace_size.rs` in release mode at the commit before the
  sites and at the latest one, and the assembly and the size of the binary are the same.
- **On, it adds no dependency** and no allocation per event (`tests/trace_alloc.rs`).
- **Nothing changes on the wire.** `tests/trace_wire.rs` puts a fixed script on two cores and the
  digest of every unit is the same with the feature off, on, and with each mask, and the same as in
  the tree before the work.
- **Never a payload byte, a key or a topic text**: the event is a plain `Copy` value of numbers.

## An example

A sink for the program layer that keeps one record for each call and each publish:

```rust
# use std::sync::{Arc, Mutex};
# use std::time::Instant;
# use link::core::{Config, TraceEvent, TraceMask};
# use link::program::{Options, TraceSink, connect_with};
# use link::trace::Recorder;
# use link::transport::Transport;
/// Keeps what a link says about its calls.
struct Calls(Mutex<Recorder>);
impl TraceSink for Calls {
    fn on_trace(&self, e: &TraceEvent, _at: Instant) {
        self.0.lock().unwrap().on_event(e);
    }
}
# fn open(transport: impl Transport + 'static, config: Config) -> Result<(), Box<dyn std::error::Error>> {
let calls = Arc::new(Calls(Mutex::default()));
let options = Options::new().trace(calls.clone(), TraceMask::DEFAULT);
let link = connect_with(transport, config, options)?;
// ... use the link, then read the finished calls:
for r in calls.0.lock().unwrap().take_finished() {
    println!("{:?}: status {}, {} moments", r.key(), r.status, r.moments.len());
}
# let _ = link; Ok(()) }
```

A sink runs inside the link's task: copy the event and return. The `tpp-link-telemetry` crate
does that for the `telemetry` crate, with a ring and a worker thread.

## The hook of the core

Three methods of `Listener`, all behind the feature, all with a default:

| Method | Does |
| --- | --- |
| `on_trace(&mut self, &TraceEvent)` | Gets each event, inside the entry point (`receive`, `tick`, `poll_send`, `call`, ...) that caused it. It must not block. It cannot call the core: the core is borrowed, so the design's rule that a hook which calls the link gets BAD_STATE holds by construction, and there is nothing to test |
| `trace_mask(&self) -> u8` | The groups wanted, bits of `TraceMask`; 0 (the default) asks for none and no event is built |
| `trace_requests_above(&self) -> bool` | True when a layer above runs the handler of a request on a task of its own and gives `HANDLER_BEGIN` and `HANDLER_END` itself through `Core::trace_handler`; the program layer says true |

A hook that panics unwinds out of the entry point, as any panic of a listener does; the core is
left as it was before the event and carries on if the caller catches it (`tests/trace/hook.rs`).

## Events

The numbers and the groups are the Kotlin runtime's (the design leaves the mask bits open):
SESSION 1, CALLS 2, ITEMS 4, PACKETS 8; the default is SESSION and CALLS, `TraceMask::ALL` is 15.

| # | Code | Group | When |
| --- | --- | --- | --- |
| 1, 2 | `SESSION_OPEN`, `SESSION_LOST` | SESSION | the session opened (`aux`: the ids agreed); it ended for a cause other than a local close (`aux`: the cause), after the DONE of every call it ended |
| 3 | `START` | CALLS, ITEMS | a message was accepted for sending (call, publish, item, END, grant) |
| 4, 5 | `FIRST_OUT`, `RETX` | CALLS, ITEMS | its first packet was taken; a packet was taken again (`aux`: the retries so far) |
| 6 | `ACKED` | CALLS, ITEMS | its final ACK arrived, with the ACK's status |
| 7 | `IN` | CALLS, ITEMS | a message arrived whole (request, reply, publish, item) |
| 8, 9 | `HANDLER_BEGIN`, `HANDLER_END` | CALLS, ITEMS | the handler of a request, publish or item began and ended |
| 10 | `REPLY_QUEUED` | CALLS | the reply was given to the core |
| 11 | `DONE` | CALLS, ITEMS | the call or message ended, with the Link status (`aux`: retries) |
| 12-14 | `PKT_OUT`, `PKT_IN`, `PKT_DROP` | PACKETS | a unit went out, came in, or was dropped (`aux`: the fragment offset, or the drop reason) |

A call at the caller is START, FIRST_OUT, ACKED, IN (the reply), DONE: 5 events. At the serving end
it is IN, HANDLER_BEGIN, HANDLER_END, REPLY_QUEUED, FIRST_OUT, ACKED, DONE: 7 (the design says 6; its
table lists HANDLER_END before REPLY_QUEUED; a core that is given a reply inside the handler gives them
the other way, and the program layer, which replies after the handler, gives them as the table does). `tests/trace/*.rs` has the exact lines of every scenario of the design.

**Fields.** `side` is 0 for the end that issued the call or message and 1 for the end that serves or
receives it (a reply's own events are side 1 at the serving end). `kind` is the message kind: 1 REQUEST, 2
REPLY, 3 CANCEL, and the stream kinds; the events of a call use 1, its reply's use 2. `my_nonce` and
`peer_nonce` key the session, `call_id` and `channel` the call, `seq` the packet, `size` the payload bytes
(of a unit for PKT_*, with its CRC), `status` an ACK status or a Link status by code, `now_ms` the time
the core was given. **Two ends join by the caller's nonce and the call id**: `my_nonce` at side 0,
`peer_nonce` at side 1.

## What the core does not give

- **No time of its own.** The core has only the `now` it is given, so `at_ns` is 0 in the core's events.
  The program layer stamps it, in nanoseconds from one point of the process, the same for every link
  of the process, so that two links in one process line up. No other time is invented.
- **`HANDLER_*` for a request** are given by the layer above (`trace_requests_above`), because the core does
  not know when the handler's task ends. For a publish and for an item the core brackets the
  listener's callback; in the program layer that callback only hands the message to a queue.
- **Control messages on channel 0** (HELLO, the handshake) give no START, IN or DONE; their packets
  show as PKT_*. A unit that fails the check of a protected session is not traced inside it.
- **A cancel** gives FIRST_OUT and ACKED at the end that cancels, and no START, IN or DONE of its own: the call it ends has its DONE.

## The program layer and the helpers

- `Options::trace(sink, mask)` sets a `TraceSink`; `on_trace(&self, &TraceEvent, Instant)` gets the
  event with the time it reached the layer. The handler of a served call runs on a task of its own,
  and takes its two moments there; they travel with the reply (no message of their own) and are
  given to the core just before it, so the events carry the handler's own stamps. A link whose mask
  lacks CALLS takes none.
- `link::trace::Recorder` (hosted, with `trace`) folds one end's events into a `CallRecord` for each
  call and publish: `key()`, the moments in the order of their `n`, the status and the retries.
- `link::trace::Ring` is the bounded queue for a sink: a push takes a lock for a few instructions,
  never allocates and never wakes a thread; a full ring drops and counts. `tests/trace_ring.rs`: 100,000
  calls with a ring nobody reads take no more than 20 % over a link with no tracer.
- `tpp-link-telemetry` (the folder `link-telemetry`) turns the events into spans.
- `tests/trace_join.rs` joins both ends of 1,000 calls over the memory wire's bad link.

## Cost

`cargo run --release -p tpp-link --example trace_cost --features program,memory,trace` (and without
`trace`) prints the p50, p99 and mean of an echo call of 12 bytes over the memory pair and the cost of
one event in the core. On the machine of the work (a Mac, a busy one, the figures move by about 4 % with the position of a
variant in the run): the core adds about 2 ns for an event, 100 allowed; a call with an empty sink is 3 to 4 %
over the same build with no sink (3 % allowed: at the budget, not clearly past it), and with the ring and the
recorder 3 to 6 % (10 % allowed). Against a build with the feature off the same two are 8 to 12 % and 10
to 12 %. The budgets are the design's and are checked by running the example, not by a test.
