# tpp-streams

Backend-agnostic publish/subscribe streams over Kafka, NATS, RabbitMQ, Redis,
MQTT, ZeroMQ, and OPC UA. A Rust port of [`runtime-go/streams`](https://github.com/the-protobuf-project/runtime-go/tree/main/streams),
built around async traits, explicit capabilities, and caller-owned clients.

One stream provider, one contract, and every transport behind it: code that
publishes and subscribes through `streams` moves from Kafka to MQTT, or adds
NATS beside RabbitMQ, by changing which provider it builds and nothing else.

## Contents

- [Install](#install)
- [Choosing a provider](#choosing-a-provider)
- [The shape every provider shares](#the-shape-every-provider-shares)
- [Getting a provider from each transport](#getting-a-provider-from-each-transport)
- [Architecture](#architecture)
- [From one provider to every transport](#from-one-provider-to-every-transport)
- [The contract](#the-contract)
- [Lifecycles and states](#lifecycles-and-states)
- [Messages, codecs and the wire](#messages-codecs-and-the-wire)
- [Headers](#headers)
- [Options](#options)
- [Delivery guarantees](#delivery-guarantees)
- [Validation](#validation)
- [Edge cases, provider by provider](#edge-cases-provider-by-provider)
- [Security](#security)
- [Errors](#errors)
- [Telemetry](#telemetry)
- [Middleware and typed views](#middleware-and-typed-views)
- [Generated topics](#generated-topics)
- [Interoperating with runtime-go](#interoperating-with-runtime-go)
- [Further reading](#further-reading)

## Install

```bash
cargo add tpp-streams --features redis   # or kafka, nats, rabbitmq, mqtt, zeromq, opcua
```

The library is imported as `streams`. Every backend is a Cargo feature, so an
application builds only the clients it talks to.

| Feature | Adds | Client crate |
| --- | --- | --- |
| `kafka` | Kafka | `rdkafka` (librdkafka, compiled from C) |
| `nats` | NATS core and JetStream | `async-nats` |
| `rabbitmq` | RabbitMQ (AMQP 0-9-1) | `lapin` |
| `redis` | Redis pub/sub, scheduled delivery, Streams | `redis` |
| `mqtt` | MQTT 5 | `rumqttc` |
| `zeromq` | ZeroMQ PUB/SUB | `zeromq` (pure Rust) |
| `opcua` | OPC UA client/server and PubSub over MQTT | `async-opcua` (pure Rust); enables `mqtt` |
| `protobuf` | the `Protobuf` codec | `prost` |
| `tls` | TLS for Redis and Kafka (the others carry rustls already) | `redis` rustls, vendored OpenSSL for librdkafka |

## Choosing a provider

| Transport | Feature | Pick it when |
| --- | --- | --- |
| Kafka | `kafka` | You need a replayable, partitioned log at high throughput, with consumer groups |
| NATS core | `nats` | You want the lowest-latency fan-out and can lose messages nobody is listening for |
| NATS JetStream | `nats` | You want NATS with durable consumers, replay, expiry and delayed redelivery |
| RabbitMQ | `rabbitmq` | You want work queues with per-message acknowledgement and publisher confirms |
| Redis pub/sub | `redis` | You already run Redis and need simple fan-out |
| Redis scheduled | `redis` | You need delivery delayed by a time (`Options::with_ttl`) |
| Redis Streams | `redis` | You already run Redis and need durable consumers and replay |
| MQTT 5 | `mqtt` | You talk to devices: persistent sessions, retained last values, shared subscriptions |
| ZeroMQ | `zeromq` | You want brokerless PUB/SUB inside a trusted network: it has no TLS |
| OPC UA client/server | `opcua` | You read and write nodes on industrial equipment |
| OPC UA PubSub over MQTT | `opcua` | You exchange OPC UA data sets through an MQTT broker (Part 14 JSON) |

What each can do beyond publish and subscribe is in
[the capability table](#from-one-provider-to-every-transport). A capability a
transport lacks returns `StreamError::Unsupported`, naming what to reach for instead.

## The shape every provider shares

Every transport works in the same five steps:

1. **Own a client** and build a provider from it. For Kafka and MQTT, you supply
   the client options instead. The provider never closes what you gave it.
2. **Create a stream** with the subjects it accepts. Publishing or subscribing to
   any other subject fails with `UnknownSubject`, so a typo fails loudly.
3. **Bind** the stream to get a `Manager`, which publishes and subscribes.
4. **Reach for a capability** (`as_durable`, `as_positioned`, `as_batch`) where you
   need more than at-most-once delivery.
5. **Close** the provider. It releases only what the provider opened.

Everything after building the provider is the same code for every transport:

```rust
use futures::StreamExt;
use streams::{Options, Stream, Streams, as_durable, typed};

#[derive(Debug, serde::Deserialize, serde::Serialize)]
struct Order { user: String, total: u32 }

async fn use_any_provider(provider: &dyn Streams) -> streams::Result<()> {
    let stream = provider.create(Stream::named("orders").subjects(["order.placed"])).await?;
    let manager = provider.bind(&stream.id).await?;

    // At most once: delivered to whoever is subscribed when it is published.
    let orders = typed::<Order>(manager.clone());
    let mut placed = orders.subscribe("order.placed", &Options::default()).await?;
    orders.publish("order.placed", &Order { user: "ada".into(), total: 42 }, &Options::default()).await?;
    let _first: Option<Order> = placed.next().await;

    // At least once, where the broker keeps messages: a named consumer survives restarts.
    match as_durable(&*manager) {
        Ok(durable) => {
            let mut deliveries = durable.consume("order.placed", "billing", &Options::default()).await?;
            if let Some(delivery) = deliveries.next().await {
                delivery.ack().await?; // or nak() / nak_after(delay) to have it redelivered
            }
        }
        Err(unsupported) => eprintln!("{unsupported}"), // core NATS, ZeroMQ and others
    }
    provider.close().await
}
```

## Getting a provider from each transport

Each block builds a provider; from there, the code above applies. Every provider
takes the client you built (for Kafka and MQTT, the options it builds each
connection from), plus a configuration struct whose `Default` is the recommended
setting. Each table lists that struct's fields.

### Kafka: `KafkaProvider::connect(ClientConfig, KafkaConfig)`

```rust,ignore
use streams::drivers::kafka::{KafkaConfig, KafkaProvider, rdkafka::ClientConfig};
let mut client = ClientConfig::new();
client.set("bootstrap.servers", "localhost:9092");
let provider = KafkaProvider::connect(client, KafkaConfig::default()).await?;
```


| Field | Default | Meaning |
| --- | --- | --- |
| `prefix` | empty | namespaces every topic, so independent sets share a cluster |
| `partitions` | 1 | partitions per subject topic: the unit of parallelism and ordering |
| `replication_factor` | 1 | brokers holding each topic; raise it on a real cluster |
| `producers` | 8 | producers publishes are spread over; a keyed message always uses the same one |
| `registry` | JSON | codec names this program decodes |
| `metrics` | none | delivery instruments for durable consumers |

The producer copy gets `acks=all`, `enable.idempotence=true` and batching
defaults unless your `ClientConfig` sets them.

### NATS: `NatsProvider::new(Client, NatsConfig)` and `JetStreamProvider::new(Client, NatsConfig)`

```rust,ignore
use streams::drivers::nats::{JetStreamProvider, NatsConfig, NatsProvider};
let client = async_nats::connect("localhost:4222").await?;
let core = NatsProvider::new(client.clone(), NatsConfig::default());          // at most once
let jetstream = JetStreamProvider::new(client, NatsConfig::default()).await?; // durable, replay
```


| Field | Default | Meaning |
| --- | --- | --- |
| `queue_group` | none | a queue group every core subscription joins |
| `ack_wait` | server default (30 s) | how long a durable delivery may stay unsettled |
| `max_deliver` | server default (unlimited) | deliveries of one message before JetStream gives up |
| `inactive_threshold` | client default (30 s) | how long an idle subscription's consumer lives on the server |
| `registry` | JSON | codec names this program decodes |
| `telemetry` | none | where durable deliveries are counted |

### RabbitMQ: `RabbitProvider::new(Arc<Connection>, RabbitConfig)`

```rust,ignore
use streams::drivers::rabbitmq::{RabbitConfig, RabbitProvider};
let conn = Arc::new(lapin::Connection::connect("amqp://localhost:5672", Default::default()).await?);
let provider = RabbitProvider::new(conn, RabbitConfig::default()).await?;
```


| Field | Default | Meaning |
| --- | --- | --- |
| `prefix` | empty | namespaces every exchange and queue |
| `prefetch` | 32 | unacknowledged messages one consumer may hold (`basic.qos`) |
| `publish_channels` | 4 | confirm-mode channels single publishes are spread over |
| `registry` | JSON | codec names this program decodes |
| `metrics` | none | delivery instruments for durable consumers |

### Redis: `RedisProvider::new` (pub/sub), `::scheduled` (delayed delivery), `::durable` (Streams)

The three Redis providers share one client type. This is the crate's quick start, on Redis Streams;
start Redis first with `docker compose -f streams/docker/compose.redis.yaml up -d --wait`.

```rust,ignore
use futures::StreamExt;
use streams::{Options, Stream, Streams, typed,
    drivers::redis::{RedisConfig, RedisProvider, redis}};

#[derive(Debug, serde::Deserialize, serde::Serialize)]
struct Order { user: String, total: u32 }

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = redis::Client::open("redis://127.0.0.1:16380")?;
    let provider = RedisProvider::durable(client, RedisConfig {
        prefix: "demo".into(), ..RedisConfig::default()
    });

    let stream = provider.create(
        Stream::named("orders")
            .subjects(["order.placed"])
            .header("lang", "rust"),
    ).await?;

    let orders = typed::<Order>(provider.bind(&stream.id).await?);
    let mut placed = orders.subscribe("order.placed", &Options::default()).await?;
    orders.publish(
        "order.placed",
        &Order { user: "ada".into(), total: 42 },
        &Options::default().header("traceparent", "00-4bf92f3577b34da6-00f067aa0ba902b7-01"),
    ).await?;
    println!("{:?}", placed.next().await);
    Ok(())
}
```


Each takes `(redis::Client, RedisConfig)`.

| Field | Default | Meaning |
| --- | --- | --- |
| `prefix` | empty | namespaces every key |
| `database` | the client's | the database whose expiry events the scheduled provider watches |
| `max_len` | unbounded | approximate cap on messages a durable subject keeps |
| `reclaim_after` | 30 s | how long a message may sit unacknowledged before another consumer takes it; also the longest delayed nak |
| `confirm_acks` | true | whether `ack()` waits for Redis to answer the XACK |
| `connections` | 1 | how many shared connections commands are spread over; raise it (16 to 64) for a TLS Redis with `appendfsync always`, which syncs about once per command per TLS connection |
| `registry` | JSON | codec names this program decodes |
| `metrics` | none | delivery instruments for durable consumers |

### MQTT: `MqttProvider::connect(MqttOptions, MqttConfig)`

```rust,ignore
use streams::drivers::mqtt::{MqttConfig, MqttOptions, MqttProvider};
let provider = MqttProvider::connect(MqttOptions::new("app", "localhost", 1883), MqttConfig::default()).await?;
```


| Field | Default | Meaning |
| --- | --- | --- |
| `prefix` | empty | namespaces every topic |
| `qos` | at least once | QoS of every publish and subscription |
| `session_expiry` | 24 h | how long the broker keeps a departed durable consumer's session |
| `client_id` | generated | client id of the publishing connection |
| `publish_timeout` | 10 s | how long a publish waits for its PUBACK |
| `publish_connections` | 1 | connections publishes are spread over, by topic, so each topic keeps its order |
| `registry` | JSON | codec names this program decodes |
| `metrics` | none | delivery instruments for durable consumers |

`MqttProvider::clear_retained(stream, subject)` removes a retained value.

### ZeroMQ: `ZmqProvider::publisher(ZmqConfig)` and `ZmqProvider::subscriber(ZmqConfig)`

```rust,ignore
use streams::drivers::zeromq::{ZmqConfig, ZmqProvider};
let publisher = ZmqProvider::publisher(ZmqConfig::new("tcp://0.0.0.0:5556")).await?;  // binds
let subscriber = ZmqProvider::subscriber(ZmqConfig::new("tcp://localhost:5556"))?;   // connects
```


| Field | Default | Meaning |
| --- | --- | --- |
| `endpoint` | required | `tcp://host:port` or `ipc:///path`; a publisher may bind port 0 |
| `settle` | 250 ms | how long `subscribe` waits for the subscription to reach the publisher |
| `registry` | JSON | codec names this program decodes |

### OPC UA client/server: `OpcUaProvider::new(Arc<Session>, OpcUaConfig)`

```rust,ignore
use streams::drivers::opcua::{OpcUaConfig, OpcUaProvider};
let provider = OpcUaProvider::new(session, OpcUaConfig::default()); // an async-opcua Session you connected
```


| Field | Default | Meaning |
| --- | --- | --- |
| `publishing_interval` | 100 ms | how often the server sends queued notifications |
| `sampling_interval` | 0 (fastest) | how often the server samples a monitored node |
| `queue_size` | 64 | a monitored item's server-side queue when no prefetch is given |
| `buffer` | 4,096 | notifications a stream holds ahead of its reader |
| `keep_alive_count` | 10 | publishing intervals before a keep-alive |
| `lifetime_count` | 60 | publishing intervals without a request before the server drops the subscription |
| `initial_value` | false | whether a new stream first delivers the node's current value |
| `max_notifications_per_publish` | 1,000 | notifications per Publish response |

A stream's subjects are node ids (`ns=3;s=Temperature`, or the stable
`nsu=<uri>;s=Temperature`, rebound after a reconnect). `publish` writes the
node's Value and returns after the server's Write response; `subscribe` is a
data-change monitored item.

### OPC UA PubSub over MQTT: `PubSubProvider::connect(MqttOptions, PubSubConfig)`

```rust,ignore
use streams::drivers::opcua::pubsub::{MqttOptions, PubSubConfig, PubSubProvider};
let provider = PubSubProvider::connect(MqttOptions::new("plant", "localhost", 1883), PubSubConfig::default()).await?;
```


| Field | Default | Meaning |
| --- | --- | --- |
| `publisher_id` | `runtime-rs-<ULID>` | the PublisherId every message is sent under; set a stable one |
| `prefix` | `opcua` | the first topic level |
| `qos` | at least once | QoS of every publish and subscription |
| `client_id` | generated | client id of the first publishing connection |
| `publish_timeout` | 10 s | how long a publish waits for its PUBACK |
| `publish_connections` | 4 | connections, chosen by topic, so each writer keeps its sequence |
| `max_dataset_messages` | 100 | DataSetMessages per NetworkMessage in a batch |
| `metadata_timeout` | 5 s | how long `metadata()` waits for the retained metadata |
| `telemetry` | none | where sequence gaps are counted |

Messages follow Part 14's JSON mapping on
`opcua/json/data/<PublisherId>/<WriterGroup>/<DataSetWriter>`;
`publish_metadata` sends retained `ua-metadata`, and `sequence_gaps()` counts
missed SequenceNumbers.

## Architecture

<p align="center">
  <img src="docs/assets/architecture.svg" alt="A provider binds a stream to a manager, which publishes and subscribes, and also offers what its broker can do." width="900">
</p>

1. **Connect** a client you own and hand it to a provider. Providers never
   close what you gave them; `Streams::close` releases only what the provider
   opened itself.
2. **Create** a stream with the subjects it accepts. Publishing or subscribing
   to anything else fails with `StreamError::UnknownSubject`, so a typo fails
   loudly instead of producing a topic nobody reads.
3. **Bind** the stream to get a `Manager`, which publishes and subscribes.
4. **Reach for a capability** with `as_durable`, `as_positioned`, or
   `as_batch`. A backend that lacks one says so with `StreamError::Unsupported`
   rather than silently giving weaker delivery.

## From one provider to every transport

The same stream provider, carried by each transport. A square marks
a capability that transport really supports.

<p align="center">
  <img src="docs/assets/capabilities.svg" alt="What each transport of a stream provider can do." width="900">
</p>

| Capability | Kafka | NATS | RabbitMQ | Redis | MQTT | ZeroMQ | OPC UA |
| --- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| Publish / Subscribe | Yes | Yes | Yes | Yes | Yes | Yes | Write / monitored item |
| Durable (ack / nak) | Yes | JetStream | Yes | Streams | Persistent session | No | No |
| Positioned replay | Yes | JetStream | No | Streams | No | No | No |
| Batch | Native | Pipelined (JetStream) | Pipelined | Pipelined | Pipelined | Each | Sequential writes |
| Headers | Record headers | NATS headers | AMQP headers | Stream fields; frame v2 on pub/sub | MQTT 5 user properties | Frame v2 | PubSub only (user properties) |
| Expiry | No | JetStream (whole seconds) | Yes (at the head of the queue) | No | Yes (whole seconds) | No | PubSub only |
| Retain (last value) | No | No | No | No | Yes | No | No |
| Delayed nak | No | JetStream | No | Streams (up to the reclaim interval) | No | No | No |
| Work shared by | Consumer group | Queue group (core); durable name (JetStream) | Durable name | Durable name | `$share/` | No | PubSub only (`$share/`) |
| Delayed delivery (`ttl`) | No | No | No | Scheduled provider | No | No | No |

## The contract

<p align="center">
  <img src="docs/assets/contract.svg" alt="Streams binds a Manager, which publishes and subscribes, and may offer Durable, Positioned and Batch; the first two lend Deliveries." width="900">
</p>

- `Publisher` and `Subscriber` are the honest intersection of every backend:
  send a payload, receive it, no promise that it survives a restart.
- `Durable`, `Positioned` and `Batch` are everything past that, and a provider
  exposes one only where its broker really has it. `as_durable(manager)`
  returns it or an `Unsupported` error that says what to reach for instead.
- A `Subscription` and a `Deliveries` are `futures::Stream`s. Dropping one is
  how it ends.

## Lifecycles and states

### A stream

<p align="center">
  <img src="docs/assets/stream-states.svg" alt="A stream is declared by create, bound any number of times, and gone after delete." width="900">
</p>

Where the declaration is kept depends on the backend: Kafka in a compacted
metadata topic, JetStream in the stream's own metadata, Redis in a metadata
key, and core NATS, RabbitMQ, MQTT, ZeroMQ and OPC UA in the provider's
process, as runtime-go keeps them.

### A subscription

<p align="center">
  <img src="docs/assets/subscription-states.svg" alt="A subscription is active before subscribe returns, and ends when it is dropped or the connection is lost." width="900">
</p>

A plain subscription delivers at most once: a message published while nothing
listens, or lost with a connection, is gone. Durable consumers exist for the
cases where that matters.

### A durable delivery

<p align="center">
  <img src="docs/assets/delivery-states.svg" alt="A delivery is lent until it is acknowledged; every other way out lends it again as the next attempt." width="900">
</p>

A durable consumer is named, and the name is the identity that survives a
restart: two processes consuming under one name share the work, and a process
that comes back resumes where the name left off.

### A connection

<p align="center">
  <img src="docs/assets/connection-states.svg" alt="A lost connection comes back within the client's retry window, or fails." width="708">
</p>

### Publishing

<p align="center">
  <img src="docs/assets/publishing.svg" alt="A publish is checked before it is sent, and returns the message id once the broker has acknowledged it." width="900">
</p>

`publish` returns only once the broker has the message. A publish that is
retried after a lost acknowledgement may be stored twice; pin `Options::id` so
consumers can recognise the duplicate.

### Consuming durably

<p align="center">
  <img src="docs/assets/consuming.svg" alt="A delivery is settled by ack once the work is done, or returned by nak and delivered again." width="900">
</p>

## Messages, codecs and the wire

There is no message type on the publish path. A value is encoded by a `Codec`
into a `Payload` (bytes plus the codec's name), and a delivered `Message`
stays encoded until you decode it into your own type.

<p align="center">
  <img src="docs/assets/wire.svg" alt="A codec turns your value into a payload, a frame carries it through the broker, and the message decodes back into your value." width="900">
</p>

| Codec | Name on the wire | Encodes |
| --- | --- | --- |
| `Json` | `json` | any `serde` type (always accepted) |
| `Protobuf` | `protobuf` | any `prost::Message` (feature `protobuf`) |
| `OpcUaValue` | `opcua.datavalue` | OPC UA `DataValue` and `Variant` |
| your own | any name | implement `Codec<T>`, or wrap bytes with `Payload::from_parts(name, bytes)` |

A receiver accepts only the codec names in its `Registry` (JSON always), and a
frame naming any other is refused when it arrives rather than handed over as
bytes nobody can read. Decoding with a codec the publisher did not use fails
with `Unsupported`, naming both.

Every broker driver frames the payload exactly as runtime-go does:

```text
version 1   0xB7 | 0x01 | uvarint len | codec name | uvarint len | message id | data
version 2   0xB7 | 0x02 | uvarint len | codec name | uvarint len | message id
                        | uvarint count | (uvarint len | key | uvarint len | value) * count | data
```

Version 2 is written only by transports with no header mechanism of their own
(Redis pub/sub and scheduled, ZeroMQ), and only when there are headers to
carry. A message without headers is always version 1, which runtime-go reads.

## Headers

Headers are a plain string-to-string map that travels beside the payload, for
anything a deployment wants to say about a message: the language that produced
it, a trace, a content type, a site. There is no schema and no key this crate
reserves.

<p align="center">
  <img src="docs/assets/headers.svg" alt="Stream and publish headers are merged and validated, then carried the way each transport can." width="900">
</p>

```rust,ignore
// Defaults for every message published through the stream.
let stream = provider.create(
    Stream::named("telemetry")
        .subjects(["sensor.reading"])
        .header("lang", "rust")
        .headers([("site", "plant-3"), ("team", "facilities")]),
).await?;

// A publish's own, laid over the stream's.
manager.publish("sensor.reading", payload,
    &Options::default().header("site", "plant-4").header("traceparent", trace)).await?;

// On the receiving side.
message.headers().get("site");          // Some("plant-4")

// Low level.
let mut h = Headers::new();
h.insert("lang", "rust");
h.extend([("site", "plant-3")]);
h.remove("site");
for (key, value) in &h { /* ... */ }
```

| Rule | Value |
| --- | --- |
| Key | non-empty, visible ASCII, no `:`, at most 256 bytes (`MAX_KEY`) |
| Value | one line of text, no control characters, at most 4,096 bytes (`MAX_VALUE`) |
| All headers of one message | at most 16 KiB together (`MAX_TOTAL`) |
| Reserved by a broker | `Nats-*` on NATS; `x-*`, `CC`, `BCC` on RabbitMQ |
| Stored | with the stream's metadata, omitted when empty, so runtime-go still reads it |
| Checked | at `create`, `update`, `publish` and `publish_batch`, failing at the call that set it |

## Options

`Options` carries per-call settings, built with chained methods. A setting that
only tunes delivery is ignored where a backend cannot honour it; a setting that
changes what the call means is refused with `Unsupported`.

<p align="center">
  <img src="docs/assets/options.svg" alt="A setting that changes what a call means is honoured or refused; any other is ignored where it cannot be honoured." width="763">
</p>

| Builder | Field | Meaning |
| --- | --- | --- |
| `with_id(id)` | `id` | publish under this id instead of a generated ULID |
| `with_group(name)` | `group` | share the subject among subscribers in a group |
| `with_prefetch(n)` | `prefetch` | messages a provider may hold ahead of the reader (default 64) |
| `with_partition_key(k)` | `partition_key` | order this message with every other carrying the same key (Kafka) |
| `with_ttl(d)` | `ttl` | delay delivery by `d` (Redis scheduled provider) |
| `with_expiry(d)` | `expires` | drop the message if it is not delivered within `d` |
| `with_retain()` | `retain` | keep the message as its subject's last value (MQTT) |
| `header(k, v)` / `headers(..)` | `headers` | this publish's headers |

## Delivery guarantees

| | Plain subscription | Durable consumer |
| --- | --- | --- |
| Delivery | at most once | at least once |
| Survives a consumer restart | no | yes, by consumer name |
| Survives a broker restart | no | yes, on a durable broker configuration |
| Redelivery | none | after `nak`, after a timeout, or after a crash |
| Duplicates | none | possible after a crash or a rebalance; pin ids to detect them |
| Ordering | per subject, as the broker orders | per partition (Kafka), per subject (others) |

A `publish` that returns `Ok` has been accepted by the broker under the
backend's strongest acknowledgement: Kafka `acks=all` with idempotence, a
JetStream PubAck, a RabbitMQ publisher confirm, an MQTT PUBACK at QoS 1, an
answered Redis command. Core NATS and ZeroMQ have no acknowledgement; a
publish there returns once the message is on its way.

## Validation

Everything below is checked before anything reaches the broker, and fails at the
call that set it:

| What | Rule | Error |
| --- | --- | --- |
| Subject | Must be declared on the stream at `create` (or `update`) | `UnknownSubject` |
| Stream id | `get`, `bind`, `update` and `delete` of an unknown id | `NotFound` |
| Headers | Key: non-empty, visible ASCII, no `:`, at most 256 bytes. Value: one line, no control characters, at most 4,096 bytes. All headers together: at most 16 KiB. Broker-reserved keys are refused (`Nats-*` on NATS; `x-*`, `CC`, `BCC` on RabbitMQ) | `InvalidHeader` |
| Options that change meaning | `ttl`, `group`, `expires`, `retain`, and `id` on a batch, where the transport cannot honour them | `Unsupported` |
| Options that only tune | `prefetch`, `partition_key`: ignored where the transport has no such setting | none |
| Codec | A received frame naming a codec outside the receiver's `Registry`, or decoding with a codec the publisher did not use | `Codec`, `Unsupported` |
| Frames | A payload that is not a frame this contract wrote | `Frame` |

## Edge cases, provider by provider

**Kafka**
- `publish` returns after `acks=all` with idempotence.
- Ordering holds per partition: give related messages the same `partition_key`.
- librdkafka is compiled from C (with OpenSSL under `tls`), so the `kafka` feature
  needs a C toolchain.

**NATS**
- Core NATS has no acknowledgement: `publish` returns once the message is sent,
  and a message published while no one listens is gone. Use JetStream for
  durability.
- JetStream expiry is in whole seconds.

**RabbitMQ**
- Expiry is checked at the head of the queue, so an expired message behind a live
  one is dropped only when it reaches the head.
- Single publishes are spread over `publish_channels` confirm-mode channels.

**Redis**
- Pub/sub and the scheduled provider carry headers in frame version 2; Streams
  carries them as entry fields.
- A delayed `nak_after` on Streams is capped by `reclaim_after`.
- The scheduled provider relies on keyspace expiry events from the database it
  watches.

**MQTT**
- Expiry is in whole seconds.
- A retained value stays on its subject until `MqttProvider::clear_retained`
  removes it.
- Each topic keeps its order because publishes are spread over connections by
  topic.

**ZeroMQ**
- There is no acknowledgement and no TLS, so use it only inside a trusted network.
- `subscribe` waits `settle` (250 ms) for the subscription to reach the publisher:
  ZeroMQ drops messages sent before a subscriber has joined.

**OPC UA**
- Client/server refuses headers: the protocol has no place for them.
- Subjects are node ids. The stable `nsu=<uri>;s=...` form is rebound after a
  reconnect.
- The RSA security policies inherit the `rsa` crate's RUSTSEC-2023-0071 advisory.

## Security

Every backend except ZeroMQ runs over TLS with the broker's own
authentication, and the secure test suites prove plaintext and
unauthenticated connections are refused.

| Backend | Transport security | Authentication tested |
| --- | --- | --- |
| Kafka | TLS (librdkafka, OpenSSL) | mutual TLS; SASL/SCRAM-SHA-512 with ACLs |
| NATS | TLS (rustls) | mutual TLS with NKey, password, or certificate-mapped users, with permissions |
| RabbitMQ | TLS (rustls) | mutual TLS with SASL EXTERNAL: the certificate is the login |
| Redis | TLS (rustls) | mutual TLS with an ACL user restricted to the driver's commands and keys |
| MQTT | TLS (rustls) | mutual TLS with certificate identity, or password with per-user ACLs |
| ZeroMQ | none | the `zeromq` crate implements neither TLS nor CURVE |
| OPC UA | Basic256Sha256 or Aes256Sha256RsaPss, SignAndEncrypt | username and password, application certificate trust |

TLS uses rustls on the `ring` provider throughout; nothing pulls in aws-lc.
OPC UA's RSA policies inherit the `rsa` crate's RUSTSEC-2023-0071 advisory.

## Errors

| Variant | When | Retrying helps |
| --- | --- | --- |
| `NotFound` | no stream under the id | no |
| `UnknownSubject` | the stream does not declare the subject | no |
| `Unsupported` | the backend cannot do what was asked | no |
| `InvalidHeader` | a header the contract or broker refuses | no |
| `Codec` | a value could not be encoded or decoded | no |
| `Frame` | a received payload was not a frame this contract wrote | no |
| `PartialBatch` | some entries of a batch failed; ids for all of them | for the failed entries |
| `Internal` | a broker or connection failure, with context | often |

`StreamError::is_settled()` says whether retrying could ever succeed;
`with_retry` gives up at once on a settled error.

## Telemetry

`streams::instrument` wraps any provider so every operation is traced, measured
and logged through tpp-telemetry, and the managers it binds keep every capability
the provider's have: `as_durable`, `as_positioned` and `as_batch` find them
through the wrapper. No OpenTelemetry type appears in the API; `streams::Telemetry`
is re-exported for callers.

```rust,ignore
// The application's signals: tpp-telemetry's Telemetry::from_tpp(&sdk, "orders")
// with its tpp-sdk feature, or one built from its own providers.
let provider = streams::instrument(provider, &telemetry, "nats");
let orders = OrderStream::bind(&*provider).await?; // generated topics, all traced
```

| Span | Kind | Covers |
| --- | --- | --- |
| `streams.publish`, `streams.publish_batch` | producer | a publish, to the broker's acknowledgement |
| `streams.subscribe`, `streams.consume` | client | opening a subscription or a durable consumer |
| `streams.receive` | consumer | one message, receipt to hand-off |
| `streams.deliver` | consumer | one delivery, receipt to ack or nak |
| `streams.create`, `get`, `update`, `delete`, `list`, `bind` | client | the provider's lifecycle |

A publish stamps the message's headers with its trace context (W3C
`traceparent`, `tracestate`) and the send time (`sent-at`). The receiving side
continues the trace, in this program or another, in Rust or Go, so
`streams.deliver` is a child of `streams.publish`, and `streams.transit.duration`
records the time between. `Message::context()` carries the receiving span to
your code. A delivery's span stays open until it is settled, so it covers the
handling, and an unsettled delivery that is dropped reports itself cancelled.

A typed topic adds what the provider cannot see with
`Topic::with_telemetry(&telemetry, "nats")`:

```text
streams.send          the publish call, encode included
  streams.encode      encoding with the topic's codec
  streams.publish     the provider's, when it is instrumented
streams.deliver       the provider's
  streams.decode      decoding with the codec the publisher used
```

## Middleware and typed views

<p align="center">
  <img src="docs/assets/middleware.svg" alt="Logging is outermost, then telemetry, then retry, which keeps the same id on each attempt." width="900">
</p>

```rust,ignore
use std::time::Duration;
use streams::{chain, typed, with_logging_middleware, with_retry_middleware, with_telemetry_middleware};

let publisher = chain(manager.clone(), [
    with_retry_middleware(3, Duration::from_millis(25)),
    with_telemetry_middleware(telemetry.clone()), // streams_published_total, streams_publish_duration_seconds
    with_logging_middleware(),          // outermost: one line per logical publish
]);
let orders = typed::<Order>(manager).with_publisher(publisher);
```

`chain` makes the last middleware outermost. `typed::<T>` encodes and decodes
JSON, `typed_with(manager, codec)` any codec, and a message that does not
decode is skipped with a warning rather than ending the subscription.

## Generated topics

`streams::topic` is the typed view's richer sibling, and the runtime
[protoc-gen-streams](https://github.com/the-protobuf-project/streams) generates
against. A `Topic<T, C>` is fixed to one subject by a `TopicSpec<T>`: a
`static` holding the subject and every default a publish or receive starts
from, so generated code is constants and the behaviour lives here.

<p align="center">
  <img src="docs/assets/topics.svg" alt="A static TopicSpec and a Manager make a Topic, which gives a typed publisher, subscriber and consumer." width="900">
</p>

| Item | What it does |
| --- | --- |
| `topic::bind(provider, stream, &[Capability])` | gets the stream, creating it when `NotFound`; adds subjects it lacks (never removes one, which another build may still use); binds it; checks the capabilities with `require` |
| `require(manager, &[Capability])` | fails with the first missing capability's `Unsupported`, in `as_durable`'s, `as_positioned`'s or `as_batch`'s own sentence |
| `Publisher` | lays the spec's key, expiry, retain and headers (static, then read from the message) under the call's own options; `publish_batch` uses `as_batch` and publishes one at a time where it is `Unsupported` |
| `Subscriber` | at most once; a message that does not decode is skipped with a warning |
| `Consumer` | at least once; a delivery that does not decode is acknowledged with a warning, since redelivering it would loop forever |
| `BatchSink` | flushes at `max_size` values or when the oldest has waited `max_delay`; `send_all` flushes on time while its source is idle |

```rust,ignore
use std::time::Duration;
use streams::{Capability, Topic, topic::{self, BatchPolicy, TopicSpec}};

fn order_id(order: &Order) -> Option<String> { Some(order.order_id.clone()) }

static PLACED: TopicSpec<Order> = TopicSpec {
    subject: "order.placed",
    consumer: "billing",
    group: None,
    headers: &[("source", "checkout")],
    header_fields: &[],
    partition_key: Some(order_id),
    expiry: None,
    retain: false,
    prefetch: None,
    batch: BatchPolicy { max_size: 100, max_delay: Duration::from_millis(10) },
};

let stream = Stream::named("orders").with_id("orders").subjects(["order.placed"]);
let manager = topic::bind(&provider, stream, &[Capability::Durable]).await?;
let placed: Topic<Order> = Topic::new(manager, streams::Protobuf, &PLACED);
placed.publisher().publish(&order).await?;          // key = order_id, header source
let mut billing = placed.consumer().consume("billing").await?;
```

The codec parameter `C` defaults to `Protobuf` with the `protobuf` feature
and has no default without it, so `Topic<Order>` means the same thing in every
build where it compiles and enabling the feature never changes it; without the
feature write the codec, `Topic<Order, Json>`.

protoc-gen-streams writes one stream type per proto service, its `TopicSpec`
statics from `streams.yaml`, and one accessor per RPC returning a `Topic`, and
depends on this crate with `features = ["protobuf"]`; the generated crate
carries no runtime of its own.

## Interoperating with runtime-go

Go and Rust services can share one broker: the frame, topic names, key
layouts, stream metadata and consumer naming match runtime-go byte for byte.
Publishing from one runtime and consuming in the other was verified in both
directions on Redis, NATS, Kafka and RabbitMQ, and from Go to Rust on MQTT.
Headers ride in each broker's own header mechanism, so a Go peer that does not
read them still reads the payload. OPC UA is Rust only.

## Further reading

- [Source and middleware](src/README.md)
- [Drivers](src/drivers/README.md)
- [Examples](examples/README.md)
- [Local brokers](docker/README.md)
- [Tests](tests/README.md)
- [Benchmarks](benches/README.md)
