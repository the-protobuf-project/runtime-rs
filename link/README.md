<p align="center">
  <img src="docs/assets/logo.svg" alt="Link" width="140">
</p>

<h1 align="center">Link for Rust</h1>

<p align="center">
  Typed messages and calls between a device and anything else.<br>
  The Rust runtime of Link: <code>tpp-link</code>, imported as <code>link</code>.
</p>

<p align="center">
  <a href="#link-for-rust"><img src="https://img.shields.io/badge/status-in%20development-DB4236" alt="Status: in development"></a>
  <a href="#install"><img src="https://img.shields.io/badge/homebrew-with%20first%20release-FCC005" alt="Homebrew: with the first release"></a>
  <a href="docs/guides/install.md"><img src="https://img.shields.io/badge/rust-1.99%2B-4186F5" alt="Rust 1.99 or newer"></a>
  <a href="docs/guides/install.md"><img src="https://img.shields.io/badge/platforms-macOS-4186F5" alt="Platforms: macOS"></a>
  <a href="docs/guides/transports.md"><img src="https://img.shields.io/badge/wires-UDP%20%7C%20Serial%20%7C%20MQTT%20%7C%20Memory-0F9C58" alt="Wires: UDP, Serial, MQTT, Memory"></a>
  <a href="../LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-blue" alt="License: Apache 2.0"></a>
  <!-- Prepared for later; show them when they are true:
  <a href="https://github.com/the-protobuf-project/runtime-rs/releases"><img src="https://img.shields.io/github/v/release/the-protobuf-project/runtime-rs" alt="Latest release"></a>
  <a href="https://github.com/the-protobuf-project/runtime-rs/actions/workflows/ci.yml"><img src="https://github.com/the-protobuf-project/runtime-rs/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://crates.io/crates/tpp-link"><img src="https://img.shields.io/crates/v/tpp-link" alt="crates.io"></a>
  -->
</p>

> [!WARNING]
> **Link is under development.** Nothing is released yet, and names and formats can still change. Do not use it in a product.

Write a `.proto`. Link generates the Rust code and carries the messages to a device over UDP or a serial line.

## Install

```sh
brew install protobuf
brew install --cask the-protobuf-project/tap/protoc-gen-link
```

> [!NOTE]
> The Homebrew package comes with the first release. Until then, [build the plugin from source](docs/guides/install.md#build-the-plugin).

Then add this library. It is not on crates.io, so use a checkout. Run `cargo add` in your crate, next to the checkout:

```sh
git clone -b feat/link https://github.com/the-protobuf-project/runtime-rs.git
cargo add --path ../runtime-rs/link --features program,udp,protobuf
```

| You want | Feature |
| --- | --- |
| UDP | `udp` |
| A serial line or USB serial | `serial` |
| Two ends in one process, for tests | `memory` |
| Encryption | `provider` |
| Call tracing | `trace` |

## Quick start

**1. Describe the service** in `proto/acme/lamp/v1/lamp.proto`:

```proto
service Lamp {
  // The lamp reports how bright it is.
  rpc PublishLevel(PublishLevelRequest) returns (google.protobuf.Empty);
  // The app sets the brightness.
  rpc SetBrightness(SetBrightnessRequest) returns (SetBrightnessResponse);
}
```

**2. Say what is a report and what is a call** in `link.yaml`:

```yaml
version: v1
max_message: 64
methods:
  - match: "acme.lamp.v1.Lamp.PublishLevel"
    kind: topic
    direction: device_to_host
  - match: "acme.lamp.v1.Lamp.SetBrightness"
    kind: call
    deadline_ms: 2000
```

**3. Generate the code** for the app side:

```sh
mkdir -p gen/host
protoc -I proto --link_out=gen/host \
  --link_opt=target=rust,api=service,role=host,config=link.yaml,lock=link.lock \
  proto/acme/lamp/v1/lamp.proto
mv gen/host/link.lock link.lock
```

**4. Use it.** This is the app in Rust:

```rust,ignore
let opts = Options { local: Some("127.0.0.1:4001".into()), ..Options::default() };
let udp = Udp::connect("127.0.0.1:4000", &opts).await?;
let link = connect(udp, link_table::config(Default::default()))?;
let lamp = Lamp::using(&link, Prost);

let mut levels = lamp.publish_level.subscribe()?;
let reply = lamp.set_brightness.call(&SetBrightnessRequest { percent: 80 }).await?;
```

To use another wire, change the `Udp::connect` line. The complete example, with the device, is in [Getting started](docs/guides/getting-started.md).

## Wires

| Wire | Feature | Tried on |
| --- | --- | --- |
| UDP | `udp` | A computer, against a C device |
| Serial and USB serial | `serial` | Simulated: a pseudo-terminal |
| Memory | `memory` | Simulated: two ends in one process |
| MQTT 5 | `mqtt` | A computer, against a test broker in the same process |
| Bluetooth, CAN | none | Not built |

## Guides

| Guide | What you do |
| --- | --- |
| [Install](docs/guides/install.md) | Build the library and the plugin, and pick features |
| [Getting started](docs/guides/getting-started.md) | Run a device and an app in Rust on one computer |
| [Transports](docs/guides/transports.md) | UDP, serial and memory in Rust |
| [Calls and streams](docs/guides/calls.md) | Publish, call, stream, and handle errors and reconnects |
| [Encryption](docs/guides/encryption.md) | Protect a link with a shared key |
| [Tracing](docs/guides/tracing.md) | See where the time of a call goes |
| [Troubleshooting](docs/guides/troubleshooting.md) | Common errors and their fixes |
| [ESP32-S3](https://github.com/the-protobuf-project/link/blob/main/docs/guides/esp32.md) | Put the device on a board |
| [Firmware updates](https://github.com/the-protobuf-project/link/blob/main/docs/guides/updates.md) | Send new firmware to a device |

> [!CAUTION]
> Encryption has had no independent security review. It is off by default.

## Benchmarks

<!-- bench-tables:begin -->
<!-- bench-tables:end -->

The first results are being measured. [How we measure](https://github.com/the-protobuf-project/link/blob/main/docs/benchmarks.md).

## Reference

[Wire specification](https://github.com/the-protobuf-project/link/blob/main/docs/spec.md) · [API](https://github.com/the-protobuf-project/link/blob/main/docs/api.md) · [Generator](https://github.com/the-protobuf-project/link/blob/main/docs/generator.md) · [Test vectors](https://github.com/the-protobuf-project/link/blob/main/docs/vectors.md) · [Examples](examples)

## License

[Apache 2.0](../LICENSE)
