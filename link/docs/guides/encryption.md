# Encryption

Protect a link with a key that both ends share. A protected link never opens a plain session. It needs the feature `provider`.

> [!CAUTION]
> Link's encryption has had no independent security review. It is off by default. Do not rely on it in a product before a review. The checksum of a plain link finds accidents, not attackers.

Both ends need the same 32-byte key under the same key id. Make a key file and copy it to both sides:

```sh
head -c 32 /dev/urandom > psk.bin
```

```rust
use link::core::{Config, Key, Security};
use link::program::{Options, connect_with};
use link::provider::Provider;
use link::udp::{Options as UdpOptions, Udp};

async fn protected() -> Result<(), Box<dyn std::error::Error>> {
    let key: Key = std::fs::read("psk.bin")?.try_into().map_err(|_| "psk.bin must hold 32 bytes")?;
    let security = Security::new(Provider::new()?, 1, move |id: u8| (id == 1).then_some(key));

    let udp = Udp::connect("127.0.0.1:4700", &UdpOptions::default()).await?;
    let link = connect_with(udp, Config::default(), Options::new().security(security))?;
    Ok(())
}
```

The handshake is Noise with a pre-shared key, then sealed packets. The specification has it in [section 10](https://github.com/the-protobuf-project/link/blob/main/docs/spec.md). `Provider` is the crypto on `ring` and `curve25519-dalek`. The core has no crypto of its own.

## When the keys differ

A protected side that meets a peer with another key, or none, never opens. The session stays established and never becomes open. `wait_open` times out, and the event `SecurityRefused` says why.

> [!TIP]
> Give both ends the same key and the same key id. Put a timeout around `wait_open`, and read `link.events()`. A wrong key looks like a peer that never answers.

The key never leaves your program. Link does not store or log it. Where it lives, and how it reaches the device, is your decision.

Not tried: a device with a real provider, a protected link over a serial line, and key rotation (not designed). The shared test vectors of the handshake pass in this runtime.

See also: [Encryption of the link repository](https://github.com/the-protobuf-project/link/blob/main/docs/guides/encryption.md), with the Go and C++ sides.
