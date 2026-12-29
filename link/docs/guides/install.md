# Install

Build the library and the plugin, and pick the features you need. Homebrew first. Until the first release, build from source.

## Homebrew

```sh
brew install protobuf
brew install --cask the-protobuf-project/tap/protoc-gen-link
```

> [!NOTE]
> Not tried: the cask does not exist yet. It comes with the first release. Use [Build the plugin](#build-the-plugin).

## Rust

You need Rust 1.99 or newer (`rust-version` in the root `Cargo.toml`). The library was built with 1.100.1 on macOS. `protoc` is needed to write your own messages.

```sh
brew install rustup protobuf && rustup default stable   # macOS
```

Not tried: Linux (`sudo apt install protobuf-compiler` and rustup from rustup.rs) and Windows. On Windows everything but `provider` was compiled, from a Mac; `provider` needs a C compiler for Windows. UDP and memory do not depend on the platform.

## Get the library

Nothing is published to a registry, so `cargo add tpp-link` fails with `could not be found in registry index`. The code is on the branch `feat/link`. Clone it and use a path dependency.

```sh
git clone -b feat/link https://github.com/the-protobuf-project/runtime-rs.git
cd runtime-rs
cargo build -p tpp-link --features program,udp,protobuf
cargo test -p tpp-link --all-features
```

The build ends without an error. The tests end with no failure. Cargo prints three warnings about unused workspace dependencies of the repository root (`config`, `opentelemetry-http`, `streams`). They are not from Link.

> [!NOTE]
> Not tried: `git clone` from GitHub. The commands ran on a copy of the same sources.

Then, in your crate next to the checkout:

```sh
cargo add --path ../runtime-rs/link --features program,udp,protobuf
```

It writes this line to `Cargo.toml`:

```toml
tpp-link = { version = "0.1.0", path = "../runtime-rs/link", features = ["program", "udp", "protobuf"] }
```

The library is imported as `link`.

## Features

`std` is on by default. Each layer above the core is a feature.

| Module | Feature | What it is |
| --- | --- | --- |
| `wire` | none | CRC-32 trailer, COBS framing, varints, packets and message headers |
| `core` | none | The state machine of the specification: no clock, no thread, no I/O |
| `error` | none | `Error`, the local results, and `Status`, the code of a finished call |
| `transport` | `tokio` | The `Transport` trait and its facts |
| `memory` | `memory` | Two ends in one process, with drop, repeat, reorder, delay and corruption from a seed |
| `udp` | `udp` | Datagrams: `Udp::connect`, `Udp::using` and `Listener` |
| `serial` | `serial` | A serial port as a byte stream on macOS, Linux and Windows |
| `program` | `program` | `connect` and `using`: a task that owns the core and the transport, and the `Link` handle |
| `codec` | `protobuf` | `Codec<T>` and `Prost`, protobuf on `prost` |
| `provider` | `provider` | The crypto of [encryption](encryption.md), on `ring` and `curve25519-dalek` |
| `trace` | `trace` | Call [tracing](tracing.md) |

Cargo is the only build system of this crate. There is no Bazel, CMake or PlatformIO file in `link/`.

> [!WARNING]
> `wire` and `core` are written for `no_std` with `alloc`, but `cargo build -p tpp-link --no-default-features` does not build today. It fails in `codec` with 6 errors: `String` and `Vec` are not found. Do not count on a `no_std` build yet.

## Build the plugin

`protoc-gen-link` is in the [link repository](https://github.com/the-protobuf-project/link). It has no dependencies, so `cargo` alone builds it.

```sh
git clone -b pairing https://github.com/the-protobuf-project/link.git
(cd link/plugin && cargo build --release)
export PATH="$PWD/link/plugin/target/release:$PATH"
```

> [!NOTE]
> Not tried: `git clone` from GitHub. The plugin was built from a copy of the sources, offline, into another target folder.

## Next

[Getting started](getting-started.md) runs a device and an app on one computer.
