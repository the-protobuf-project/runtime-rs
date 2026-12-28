# tpp-link

Link is a message link between a device and anything else: a small protocol that carries
publish, subscribe, request and reply, and streaming calls over UDP, a serial line, or any
transport that moves bytes, with the same wire and the same state machine on a microcontroller
and on a server. This crate is the Rust runtime of Link, written from the specification and
tested with the vectors that the C, Kotlin and Go runtimes pass. It is the Rust twin of
[`runtime-go/link`](https://github.com/the-protobuf-project/runtime-go/tree/main/link), and the two
agree on the wire.

## Contents

- [Install](#install) and [the modules and features](#the-modules-and-the-features)
- [Connect and using](#connect-and-using)
- [Publish, call and stream](#publish-call-and-stream)
- [The transports](#the-transports)
- [Errors](#errors) and [the generated service code and the starter](#the-generated-service-code-and-the-starter)
- [Security](#security) and [what is tested](#what-is-tested)
- [What is not built](#what-is-not-built) and [diagrams wanted](#diagrams-wanted)

## Install

```bash
cargo add tpp-link --features program,udp,protobuf
```

The package is `tpp-link` and the library is imported as `link`. It is not published yet.

## The modules and the features

| Module | Feature | What it is |
| --- | --- | --- |
| `wire` | none | The bytes: CRC-32 trailer, COBS framing, the stream splitter, varints, packets and message headers. `no_std` with `alloc` |
| `core` | none | The state machine of the specification: no clock, no thread, no I/O. You call `receive`, `tick` and `poll_send` with the time in milliseconds. `no_std` with `alloc` |
| `error` | none | `Error`, the local results of the C contract, and `Status`, the code of a finished call |
| `transport` | `tokio` | The `Transport` trait, its facts (unit size, order, integrity, reliability) and events |
| `memory` | `memory` | A wire of two ends in one process, with drop, repeat, reorder, delay and corruption from a seed |
| `udp` | `udp` | Datagrams: `Udp::connect`, `Udp::using` and `Listener` |
| `serial` | `serial` | A tty as a byte stream on macOS and Linux, termios through `rustix`, no `unsafe` |
| `program` | `program` | `connect` and `using` (`connect_with` and `using_with` take `Options`, such as the protection): a task that owns the core and the transport, and the `Link` handle |
| `trace` | `trace` | Call tracing, off by default: typed events from the core, a `TraceSink` for the program layer and a recorder; `docs/tracing.md` |
| `codec` | `protobuf` for `Prost` | `Codec<T>` and `Raw`; `Prost` is protobuf (codec id 1) on `prost` |

`std` is a default feature. `wire` and `core` build without it. The binary `linkpeer` is the peer
that the interop harness drives.

## Connect and using

`connect` owns the transport and closes it with the link; `using` borrows a socket or a tty that
the program keeps and never closes it. Both return `Arc<dyn Link>` and need a tokio runtime.

```rust,no_run
use std::sync::Arc;
use link::core::Config;
use link::program::{connect, using};
use link::udp::{Options, Udp};
use tokio::net::UdpSocket;

# async fn open() -> Result<(), Box<dyn std::error::Error>> {
let opts = Options { mtu: 244, ..Options::default() };
let udp = Udp::connect("192.168.1.20:4000", &opts).await?;
let link = connect(udp, Config::default())?;
link.wait_open().await?;

let sock = Arc::new(UdpSocket::bind("0.0.0.0:4001").await?);
sock.connect("192.168.1.21:4000").await?;
let borrowed = using(Udp::using(sock.clone(), &opts)?, Config::default())?;
borrowed.close().await?; // the socket is still yours
# Ok(()) }
```

## Publish, call and stream

A topic and a method are an id (32 and above, below the agreed count of names) on a channel. The
payload is bytes; `link::program::typed` adds a codec on top.

```rust,no_run
use std::time::Duration;
use link::program::{Link, LinkError, Method, Topic, from_fn};

# async fn calls(link: &dyn Link) -> Result<(), LinkError> {
let topic = Topic { id: 33, channel: 1, acknowledged: true };
link.publish(topic, b"21.5").await?; // OK means the peer got it, once
let mut sub = link.subscribe(topic)?;
if let Some(m) = sub.next().await { println!("{} bytes", m.payload.len()); }

let method = Method { id: 34, channel: 2, deadline: Duration::from_secs(2) };
let _stop = link.serve(method, from_fn(|req| async move { Ok(req) }))?; // keep the guard
let reply = link.call(method, b"ping").await?; // dropping this future cancels the call
# let _ = reply; Ok(()) }
```

A handler's future is dropped when its call ends (cancel, deadline, session lost, link closed);
`link::program::current::ended()` tells a handler that wants to know. A streaming method has
credit as back-pressure and a window of 4 items by default:

```rust,no_run
use std::sync::Arc;
use link::error::Status;
use link::program::{Link, LinkError, Method, Served, stream_fn};

# async fn streams(link: &dyn Link) -> Result<(), LinkError> {
let method = Method { id: 35, channel: 3, deadline: std::time::Duration::from_secs(10) };
let _stop = link.serve_stream(method, stream_fn(|call: Arc<Served>| async move {
    for i in 0..3u8 {
        call.send(&[i]).await.map_err(|_| Status::CANCELLED)?;
    }
    Ok(Vec::new())
}))?;
let stream = link.open_stream(method, b"go").await?;
while let Some(item) = stream.recv().await? { println!("{item:?}"); }
# Ok(()) }
```

Typed functions take a `Codec<T>`, here prost messages:

```rust,no_run
use link::codec::Prost;
use link::program::typed::{call_typed, serve_typed};
use link::program::{Link, LinkError, Method};

#[derive(Clone, PartialEq, prost::Message)]
struct Ping { #[prost(string, tag = "1")] text: String }

# async fn typed(link: &dyn Link, method: Method) -> Result<(), LinkError> {
let _stop = serve_typed(link, method, Prost, |p: Ping| async move { Ok(p) })?;
let pong: Ping = call_typed(link, method, &Prost, &Ping { text: "hi".into() }).await?;
# let _ = pong; Ok(()) }
```

An `Arc<dyn Link>` is passed to these functions as `&*link`.

## The transports

| Transport | Facts | Use it for |
| --- | --- | --- |
| `memory` | whole units, ordered, reliable, or spoiled on purpose | tests, a device and a host in one process |
| `udp` | whole units, no order, no promise of arrival, unit 24 to 1400 | Wi-Fi and Ethernet devices |
| `serial` | a byte stream: COBS frames and a CRC trailer are added | UART and USB serial |

A transport that lacks a fact the program requires is refused by name when it is made.

## Errors

| Error | Meaning |
| --- | --- |
| `LinkError::Core(Error)` | The core refused the call and sent nothing: `NotOpen`, `UnknownId`, `WouldBlock`, `InvalidArgument` and the others of the C contract |
| `LinkError::Status(Status)` | The call ended with a status other than OK: the peer's, `DEADLINE_EXCEEDED`, `UNAVAILABLE` when the session was lost, `CANCELLED` |
| `LinkError::Closed` | The link, or its transport, ended |
| `LinkError::AlreadyServed` | The method has a handler |
| `LinkError::Config` and `Codec` | Settings that cannot be used; a value that did not encode or a payload that did not decode |

A guard that ends what it holds when dropped (`Stop`, `Subscription`, `Stream`) is `#[must_use]`:
`let _ = link.serve(..)` drops it at once and serves nothing; bind it to a name.

## The generated service code and the starter

`protoc-gen-link` with `target=rust` writes one module for each service and a table unit for the
link, over the typed functions above; `examples/` holds the starter, the Thermometer service of
the link repository (a topic, a call and a server stream), as the Go runtime has it:

- `starter/generated`: the code of the roles host and device, as copies that a test compares byte
  for byte with the golden files of the plugin (set `TPP_LINK_REPO`; without the repository the
  test says SKIPPED and compares nothing);
- `starter/acme.rs`: the payload messages as prost types written by hand, checked against the
  descriptor set of the proto field by field;
- `starter_host`: `cargo run -p tpp-link --features program,udp,protobuf --example starter_host -- 4001 4000`
  runs eight phases (`-case bounds`: the twelve steps at the limits) and prints the `host: ...` lines of the Go host;
  it has passed against the C device and the C++ device of runtime-cpp over UDP on 127.0.0.1;
- a Rust device on the generated code of the role device, tested with the host over the memory
  transport (`cargo test -p tpp-link --all-features --test starter`).

## Security

A link may be protected with a pre-shared key (spec section 10); off by default, it is then as it was.
**This design has not had an independent review; a product must not rely on it before one.** Nothing
here is called secure. `docs/security.md` has the example, the crates and what to review first.

## What is tested

- The shared vectors (`testdata/vectors`, copied with a sha256 list): 1665 cases, 1665 passed,
  0 failed, 0 skipped with the features `provider` and `test-hooks` (`--all-features`); without them the
  189 cases that need security are skipped by name and counted (1476 passed). `docs/vector-status.md`
  has the table. The Noise object also reproduces the cacophony entry of the shared files byte for byte.
- Unit and integration tests of every layer, a fuzz of the wire, and a soak of 10,000 messages over
  the mild and harsh profiles of the memory wire with a watchdog.
- Interop, reported with the interop peer `linkpeer` and not run again for this guide: against the C
  peer and the Go peer, 16 of 16 and 10 of 10 runs each way (lockstep and real time over UDP), and the
  harsh run of 10,000 messages. `LINK_GO_PEER` adds the Go peer to the tests. A protected `linkpeer` ran by hand against the protected C peer (`docs/security.md` section 14).

## What is not built

Bluetooth, CAN and MQTT transports.

## Diagrams wanted

Not drawn yet, as brand-kit SVGs with a `.diagram.ts` in `docs/assets`: the layers; the owner task;
the open path; a call with deadline and cancel; credit and consume; the starter's host and device.

See `DESIGN.md` for the decisions and `docs/` for the design of the core, the program layer and the tests.
