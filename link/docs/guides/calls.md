# Calls and streams

Publish a message, call a method, stream items, and handle errors and reconnects. These snippets use the lower layer with byte payloads. The code that `protoc-gen-link` writes wraps the same calls with your types: see [Getting started](getting-started.md).

A topic or a method is an id on a channel. Ids start at 32. `names_count` says how many ids exist, and both sides must use the same ones. With the default settings, channels run from 1 to 3.

## Publish

```rust
use link::codec::Prost;
use link::program::typed::{publish_typed, subscribe_typed};
use link::program::{Link, LinkError, Topic};

#[derive(Clone, PartialEq, prost::Message)]
struct Reading { #[prost(sint32, tag = "1")] centi_celsius: i32 }

async fn publish(link: &dyn Link) -> Result<(), LinkError> {
    let best_effort = Topic { id: 32, channel: 1, acknowledged: false };
    link.publish(best_effort, b"21.5").await?; // returns when the core has queued it

    let acknowledged = Topic { id: 33, channel: 1, acknowledged: true };
    link.publish(acknowledged, b"21.5").await?; // returns when the peer has it, exactly once

    let mut sub = link.subscribe(acknowledged)?; // any number of subscriptions, each gets every message
    if let Some(m) = sub.next().await { println!("{} bytes", m.payload.len()); }

    // With a codec, the value is the type of your message.
    publish_typed(link, best_effort, &Prost, &Reading { centi_celsius: 2150 }).await?;
    let mut typed = subscribe_typed::<Reading, _>(link, best_effort, Prost)?;
    if let Some(t) = typed.next().await { println!("{}", t.value.centi_celsius); }
    Ok(())
}
```

> [!WARNING]
> Subscribe before the other side publishes. An acknowledged publish to a peer with no subscriber for that id ends with status 12.

## Call

A served handler is a function from the request bytes to the reply bytes. Its future is dropped when its call ends: cancel, deadline, session lost or link closed. `link::program::current::ended()` tells a handler that wants to know. The deadline of the method covers the call.

```rust
use std::time::Duration;
use link::program::{Link, LinkError, Method, from_fn};

async fn calls(link: &dyn Link) -> Result<(), LinkError> {
    let method = Method { id: 34, channel: 2, deadline: Duration::from_secs(2) };
    let _stop = link.serve(method, from_fn(|req| async move { Ok(req) }))?; // keep the guard
    let reply = link.call(method, b"ping").await?; // dropping this future cancels the call
    Ok(())
}
```

> [!WARNING]
> `let _ = link.serve(..)` drops the guard at once and serves nothing. A call to it ends with status 12. Bind the guard to a name.

## Stream

A streaming method has credit as back-pressure and a window of 4 items by default. The deadline of the method covers the whole stream, and dropping the stream cancels it.

```rust
use std::sync::Arc;
use link::error::Status;
use link::program::{Link, LinkError, Method, Served, stream_fn};

async fn streams(link: &dyn Link) -> Result<(), LinkError> {
    let method = Method { id: 35, channel: 3, deadline: std::time::Duration::from_secs(10) };
    let _stop = link.serve_stream(method, stream_fn(|call: Arc<Served>| async move {
        for i in 0..3u8 {
            call.send(&[i]).await.map_err(|_| Status::CANCELLED)?;
        }
        Ok(Vec::new())
    }))?;
    let stream = link.open_stream(method, b"go").await?;
    while let Some(item) = stream.recv().await? { println!("{item:?}"); }
    Ok(())
}
```

The typed shapes, client stream and bidirectional, are `open_client_stream` and `open_bidi_stream` in `link::program::typed`. The generated code wraps all three.

## Errors

`LinkError` says which layer refused.

| Error | Meaning |
| --- | --- |
| `LinkError::Core(Error)` | The core refused the call and sent nothing: `NotOpen`, `UnknownId`, `WouldBlock`, `InvalidArgument` and the others of the C contract |
| `LinkError::Status(Status)` | The call ended with a status other than OK: the peer's, `DEADLINE_EXCEEDED`, `UNAVAILABLE` when the session was lost, `CANCELLED` |
| `LinkError::Closed` | The link, or its transport, ended |
| `LinkError::AlreadyServed` | The method has a handler |
| `LinkError::Config`, `Security`, `Codec` | Settings that cannot be used; a protection that was refused; a value that did not encode or a payload that did not decode |

A guard that ends what it holds when dropped (`Stop`, `Subscription`, `Stream`) is `#[must_use]`.

## Reconnects

There is no reconnect code to write. The core opens a new session when the peer comes back, and `link.events()` tells you about it.

```rust
use link::core::EventCode;
use link::error::Status;
use link::program::{Link, LinkError, Method};

async fn errors(link: &dyn Link, method: Method) {
    let mut events = link.events();
    tokio::spawn(async move {
        while let Ok(event) = events.recv().await {
            match event.code {
                EventCode::Open => println!("open"),
                EventCode::Lost => println!("session lost, cause {}", event.arg),
                other => println!("event {}", other.name()),
            }
        }
    });

    match link.call(method, b"ping").await {
        Ok(reply) => println!("{} bytes", reply.len()),
        Err(LinkError::Status(Status::DEADLINE_EXCEEDED)) => println!("no answer in time"),
        Err(LinkError::Status(Status::UNAVAILABLE)) => println!("session lost during the call"),
        Err(other) => println!("{other}"),
    }
}
```

A host called every 500 ms. The device was stopped with `kill -9` and started again three seconds later. Repeated lines are left out:

```text
watch: open
watch: reply PING
watch: no answer in time
watch: no answer in time
watch: session lost, cause 3
watch: open
watch: reading 21.0
watch: reply PING
```

While the peer is gone, calls time out. The session is lost when the peer starts again (cause 3, a peer restart) or when the sends run out of retries (cause 1). Until it opens again, calls fail with `link: NOT_OPEN`.

See also: the [calls guide of the link repository](https://github.com/the-protobuf-project/link/blob/main/docs/guides/calls.md), in Go and C++.
