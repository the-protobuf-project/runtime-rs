# Getting started

Run a device and an app, both in Rust, on one computer over UDP on `127.0.0.1`. The service is a lamp: the device reports its level, and the app sets its brightness.

You need Rust 1.99 or newer, `protoc` and `protoc-gen-link` on `PATH`. See [Install](install.md). Put the project next to your checkout of `runtime-rs`.

## The project

```sh
cargo new --lib lamp-app && cd lamp-app
mkdir -p proto/acme/lamp/v1 src/bin
```

`proto/acme/lamp/v1/lamp.proto`:

```proto
syntax = "proto3";

package acme.lamp.v1;

import "google/protobuf/empty.proto";

// A lamp that an app can switch.
service Lamp {
  // The lamp reports how bright it is.
  rpc PublishLevel(PublishLevelRequest) returns (google.protobuf.Empty);
  // The app sets the brightness.
  rpc SetBrightness(SetBrightnessRequest) returns (SetBrightnessResponse);
}

message PublishLevelRequest {
  int32 percent = 1;
}

message SetBrightnessRequest {
  int32 percent = 1;
}

message SetBrightnessResponse {
  int32 percent = 1;
}
```

`link.yaml`:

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

## Generate

Generate the code for both roles. The first run writes `link.lock`, which keeps the ids of the methods. Move it to the root and commit it. Later runs read it.

```sh
for role in host device; do
  mkdir -p gen/$role
  protoc -I proto --link_out=gen/$role \
    --link_opt=target=rust,api=service,role=$role,config=link.yaml,lock=link.lock \
    proto/acme/lamp/v1/lamp.proto
done
mv gen/host/link.lock link.lock && rm gen/device/link.lock
```

Each role gets two files: `acme/lamp/v1/lamp_link.rs`, the service, and `link_table.rs`, the numbers of the whole link.

## The crate

`Cargo.toml`:

```toml
[package]
name = "lamp-app"
version = "0.1.0"
edition = "2024"

[dependencies]
tpp-link = { path = "../runtime-rs/link", features = ["program", "udp", "protobuf"] }
prost = "0.14"
tokio = { version = "1", features = ["rt-multi-thread", "macros", "time"] }

[build-dependencies]
prost-build = "0.14"
```

`build.rs` writes the message types with `prost-build`:

```rust
fn main() {
    prost_build::compile_protos(&["proto/acme/lamp/v1/lamp.proto"], &["proto"]).unwrap();
}
```

`src/lib.rs` puts the messages where the generated code looks for them, `crate::acme::lamp::v1`:

```rust
// The messages that prost-build writes. The generated code names them as crate::acme::lamp::v1.
pub mod acme {
    pub mod lamp {
        pub mod v1 {
            include!(concat!(env!("OUT_DIR"), "/acme.lamp.v1.rs"));
        }
    }
}

// The code of protoc-gen-link, one module for each role.
pub mod device;
pub mod host;
```

`src/host.rs`. `src/device.rs` is the same with `device` in the paths:

```rust
//! The code of protoc-gen-link for the role host.

#[path = "../gen/host/link_table.rs"]
pub mod link_table;
#[path = "../gen/host/acme/lamp/v1/lamp_link.rs"]
pub mod lamp_link;
```

## The device

`src/bin/lamp_device.rs`:

```rust
use std::time::Duration;

use lamp_app::acme::lamp::v1::{PublishLevelRequest, SetBrightnessResponse};
use lamp_app::device::{lamp_link::Lamp, link_table};
use link::codec::Prost;
use link::core::State;
use link::program::connect;
use link::udp::{Options, Udp};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // The device listens on port 4000 and talks to port 4001.
    let opts = Options { local: Some("127.0.0.1:4000".into()), ..Options::default() };
    let udp = Udp::connect("127.0.0.1:4001", &opts).await?;
    let link = connect(udp, link_table::config(Default::default()))?;
    let lamp = Lamp::using(&link, Prost);

    let mut level = 0;
    // Keep the guard: dropping it stops the service.
    let _brightness = lamp.set_brightness.serve(|request| async move {
        println!("lamp: brightness set to {}", request.percent);
        Ok(SetBrightnessResponse { percent: request.percent })
    })?;

    link.wait_open().await?;
    link_table::check(&*link).await?;
    while link.state() == State::Open {
        lamp.publish_level.publish(&PublishLevelRequest { percent: level }).await?;
        level = (level + 40) % 120;
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    link.close().await?;
    Ok(())
}
```

## The app

`src/bin/lamp_host.rs`:

```rust
use std::time::Duration;

use lamp_app::acme::lamp::v1::SetBrightnessRequest;
use lamp_app::host::{lamp_link::Lamp, link_table};
use link::codec::Prost;
use link::program::connect;
use link::udp::{Options, Udp};
use tokio::time::timeout;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // The app listens on port 4001 and talks to port 4000.
    let opts = Options { local: Some("127.0.0.1:4001".into()), ..Options::default() };
    let udp = Udp::connect("127.0.0.1:4000", &opts).await?;
    let link = connect(udp, link_table::config(Default::default()))?;
    let lamp = Lamp::using(&link, Prost);

    let mut levels = lamp.publish_level.subscribe()?;
    timeout(Duration::from_secs(10), link.wait_open()).await??;
    link_table::check(&*link).await?;

    for _ in 0..2 {
        let Some(level) = levels.next().await else { break };
        println!("app: level {}", level.value.percent);
    }
    let reply = lamp.set_brightness.call(&SetBrightnessRequest { percent: 80 }).await?;
    println!("app: lamp answered {}", reply.percent);
    link.close().await?;
    Ok(())
}
```

`link_table::config` sets the ids, the digests and the message size from the proto. `link_table::check` fails with `UNKNOWN_ID` when the two sides were generated from different protos.

## Run

Start the device in one terminal and the app in another:

```sh
cargo run --bin lamp_device    # terminal 1
cargo run --bin lamp_host      # terminal 2
```

The app prints:

```text
app: level 0
app: level 40
app: lamp answered 80
```

The device prints:

```text
lamp: brightness set to 80
```

The device ends by itself when the app closes the link.

> [!TIP]
> Start the app first and it waits up to 10 seconds for the device. Then `wait_open` times out and the program ends with `Error: Elapsed(())`.

## Next

- Another wire: [Transports](transports.md).
- Publish, call, stream and errors: [Calls and streams](calls.md).
- The same service with a C++ device: the [link guide](https://github.com/the-protobuf-project/link/blob/main/docs/guides/getting-started.md).
