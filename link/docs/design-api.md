# Link for Rust: the program-facing API (c)

Next package. This file fixes the shape so `core` is written for it. The Go layer (`runtime-go/link`, `docs/design-api.md` there) is the
model; this is the same API in Rust terms. Nothing here is built yet.

## The contract type

```rust
#[derive(Clone)]
pub struct Link { /* Arc of the owner task's handle */ }
impl Link {
    pub async fn publish(&self, topic: Topic, payload: &[u8]) -> Result<(), LinkError>;
    pub async fn subscribe(&self, topic: Topic) -> Result<Subscription, LinkError>;   // a futures::Stream of Message
    pub async fn call(&self, method: Method, request: &[u8], opts: CallOptions) -> Result<Vec<u8>, LinkError>;
    pub fn serve(&self, method: Method, handler: impl Handler) -> Result<Served, LinkError>;
    pub async fn open_stream(&self, method: Method, request: &[u8], opts: CallOptions) -> Result<Stream, LinkError>;
    pub fn serve_stream(&self, method: Method, handler: impl StreamHandler) -> Result<Served, LinkError>;
    pub fn state(&self) -> State;
    pub async fn wait_open(&self) -> Result<(), LinkError>;
    pub fn events(&self) -> Events;          // a Stream of Event; a lagging reader loses the oldest (queue of 64)
    pub fn info(&self) -> Info;              // the peer's HELLO: version, channels, windows, names
    pub fn counters(&self) -> Counters;      // a snapshot of the 35 counters
    pub async fn close(&self) -> Result<(), LinkError>;  // idempotent; waits for the owner task
}
```

A `Subscription` is a `Stream`; dropping it ends the subscription, as in `streams`. A `Served` is a guard: dropping it removes the handler.
`Topic { id, channel, acknowledged }` and `Method { id, channel, deadline }` are plain `Copy` values. Typed calls are free functions over
any `Link` and a `Codec<T>`: `publish_typed`, `subscribe_typed`, `call_typed`, `serve_typed`; generated code uses these and the three
stream shapes (`CallServerStream`, `OpenClientStream`, `OpenBidiStream` and the `serve_*` twins, as in Go).

## Connect owns, Use borrows

```rust
pub async fn connect(target: &str, cfg: Config) -> Result<Link, LinkError>;      // opens what it uses and closes it with the link
pub async fn using(borrowed: &UdpSocket, cfg: Config) -> Result<Link, LinkError>; // never closes what it was given
```

In each transport module (`link::udp`, `link::serial`...), under its feature. Both end in one function, `Link::start(transport, cfg,
Ownership)`, that builds the owner task; a program with a transport of its own calls it too. `using` returns an error where `streams` does
not: it refuses a socket that is not connected, a bad unit size and a required fact the transport lacks, by name (spec 4.1).

## Cancel, deadline, drop

| In Rust | On the wire | Result |
| --- | --- | --- |
| `CallOptions::deadline` (else `Method::deadline`, else `Config::deadline`, default 30 s) | `deadline_ms` of the REQUEST: the time left, rounded up, clamped to 1..2097151; longer is "none" and held locally | `LinkError::Status(DEADLINE_EXCEEDED)` |
| the `call` future is dropped | one CANCEL for the call id, then the call is forgotten (spec 7.3) | nothing: the future is gone |
| the session is lost | none | `Status(UNAVAILABLE)` |
| the peer answered a status | none | `Status { code, detail }` for a non-zero status |

When the call ends before a unary handler does (CANCEL, expiry, loss, the link closing) the handler's future is dropped and no reply goes; a handler
that wants to know asks `program::current::ended()` (an owned future, the cause as a `LinkError`) and `program::current::deadline()`, as a stream handler
asks `Served::ended`. A stream handler is not dropped: its `recv` and `send` return the cause, and a failed message (STREAM_FAILED) still makes its
REPLY carry the status.

## Back-pressure and streams

Subscriptions have a queue of 16 (`Config::subscribe_buffer`); the owner's `try_send` fails when it is full, the listener answers BUSY and
the sender resends (spec 6.6), so a slow subscriber costs the sender's resends and never the owner's time. An acknowledged message goes to
all subscribers of a topic or to none. Streaming is credit: `Stream::send` waits while the peer has no room; `recv` calls `consume` after
the item was taken; nothing is buffered beyond the window W (1..15, default 4; `StreamWindow::OFF` makes a stream call fail with
`Unsupported`). `Stream` is a `futures::Stream` of `Result<Item, LinkError>` and ends with `None` after a status OK END.

## Configuration and codecs

`Config` has the fields and the defaults of the Go one (`frag_window` 8, `stream_window` 4, `max_packet`, `channels`, `max_message`,
`rx_slots`, `tx_slots`, `max_calls`, `ack_timeout`, `retries`, `reassembly`, `setup_timeout`, `deadline`, `names`, `schema_digest`, `codecs`,
`subscribe_buffer`) with a builder, and `validate()` refuses a bad one by name before anything is built. `trait Codec<T>` has `id()`,
`encode(&T)` and `decode(&[u8])`; ids are spec 9.1 (0 raw, 1 protobuf, 2 flatbuffers, 3 capnp, 4 cbor, 5 json). A payload that does not
decode is dropped and counted, never delivered as a default value.

## Events

`Event` is an enum: transport up and down, HELLO exchanged, SETUP done, OPEN, session lost with one of the causes (retries, CLOSE received,
peer restart, transport down, setup timeout, MTU), a packet dropped with its reason, a call expired. `Counters` are the 35 of the spec in
the order of the interop `counters` line.

## Transports (trait)

```rust
#[async_trait]
pub trait Transport: Send {
    fn facts(&self) -> Facts;                                  // boundaries, integrity, ordered, reliable, mtu
    async fn recv(&mut self) -> Result<TransportEvent, TransportError>;  // Up, UnitSize(n), Received(bytes), Down
    async fn send(&mut self, unit: &[u8]) -> Result<(), TransportError>;
    async fn close(&mut self) -> Result<(), TransportError>;   // idempotent
}
```

Rules as in Go: events are in order, a unit given to `send` may be reused when it returns, `send` after `close` is an error and never a
panic. `Check(facts, require)` refuses by name what the caller required and the transport lacks. The owner polls the core for a unit only
when the writer is idle, so the core's retransmit and ACK timers run against the moment a unit leaves.
