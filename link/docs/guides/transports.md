# Transports

Open a link over UDP, a serial line or memory. `connect` opens the wire and owns it. `using` borrows a wire that your program already holds and never closes it. To change the wire, change one line. The messages, the calls and the generated code stay as they are.

| Transport | Feature | Facts | Use it for |
| --- | --- | --- | --- |
| `memory` | `memory` | whole units, ordered, reliable, or spoiled on purpose | tests, a device and an app in one process |
| `udp` | `udp` | whole units, no order, no promise of arrival, unit 24 to 1400 bytes | Wi-Fi and Ethernet devices |
| `serial` | `serial` | a byte stream: Link adds COBS frames and a CRC trailer | UART and USB serial |

Both functions return an `Arc<dyn Link>` and need a tokio runtime. A transport that lacks a fact the program requires is refused by name when it is made.

## UDP

```rust
use link::core::Config;
use link::program::{connect, using};
use link::udp::{Listener, Options as UdpOptions, Udp};

async fn udp() -> Result<(), Box<dyn std::error::Error>> {
    // UDP to one address. The unit size (mtu) is 24 to 1400 bytes.
    let opts = UdpOptions { mtu: 244, ..UdpOptions::default() };
    let link = connect(Udp::connect("192.0.2.20:4000", &opts).await?, Config::default())?;

    // UDP from one port, one link for each remote address.
    let mut listener = Listener::listen("0.0.0.0:4000", &opts).await?;
    while let Some(peer) = listener.accept().await {
        let _device = connect(peer, Config::default())?; // keep it, serve on it, subscribe to it
    }

    // A socket your program keeps: `using` never closes it.
    let sock = std::sync::Arc::new(tokio::net::UdpSocket::bind("0.0.0.0:4001").await?);
    sock.connect("192.0.2.21:4000").await?;
    let borrowed = using(Udp::using(sock.clone(), &opts)?, Config::default())?;
    Ok(())
}
```

Each side binds a port and names the other's, so the two programs cross their ports. Choose UDP when the device and the app share a network. UDP loses, repeats and reorders datagrams, and Link repairs that.

Not tried: UDP through a router, and Linux.

## Serial

Serial is for macOS, Linux and Windows, where the port is a name like `COM3`. The Windows code is tested over a named pipe and has not run with a real port. It needs the feature `serial`.

```rust
use link::core::Config;
use link::program::connect;
use link::serial::{Options, Serial};

async fn serial() -> Result<(), Box<dyn std::error::Error>> {
    // A tty. mtu is the packet size, 20 to 65535.
    let opts = Options { baud: 115_200, mtu: 128, ..Options::default() };
    let link = connect(Serial::connect("/dev/ttyACM0", &opts).await?, Config::default())?;
    Ok(())
}
```

The name of the tty depends on your system. Not tried: a real serial port or a board. The tests run on a pseudo-terminal.

## Memory

Two ends in one process. The wire can drop, repeat, reorder, delay and corrupt units, from a seed, so a test can be run again.

```rust
use link::core::Config;
use link::memory::{Impairment, Wire, WireOptions};
use link::program::connect;

fn memory() -> Result<(), Box<dyn std::error::Error>> {
    let wire = Wire::new(WireOptions { impairment: Impairment::harsh(7), ..WireOptions::default() });
    let (a, b) = (connect(wire.a(), Config::default())?, connect(wire.b(), Config::default())?);
    Ok(())
}
```

## Not built

Bluetooth, CAN and MQTT are not built in this runtime. A Rust program on a computer reaches a board over UDP or a serial line. The board is a C++ device: see the [ESP32-S3 guide](https://github.com/the-protobuf-project/link/blob/main/docs/guides/esp32.md).

The other languages and the wires they have: [Transports of the link repository](https://github.com/the-protobuf-project/link/blob/main/docs/guides/transports.md).
