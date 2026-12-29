# updates

**Send firmware to a device over a [link](../link), and know how it went.**

```toml
[dependencies]
tpp-updates = { git = "https://github.com/the-protobuf-project/runtime-rs" }
tpp-link = { git = "https://github.com/the-protobuf-project/runtime-rs", features = ["udp"] }
```

A device takes an image only with a signature that it trusts. It restarts into the new image on trial, and keeps it when it is
confirmed; otherwise the old image runs again.

## Send a release

```rust,no_run
use updates::{Outcome, Release, RunOptions, Signed, new_attempt_id};

# async fn send(transport: link::udp::Udp) -> Result<(), Box<dyn std::error::Error>> {
let host = updates::connect(transport, link::core::Config::default())?
    .with_recorder(|record| println!("{}: {}", record.id, record.state));

let signed = Signed::from_bytes(&std::fs::read("app.manifest")?)?;
let release = Release::open(signed, "app.bin")?;

let attempt = host.run(&release, new_attempt_id(), &RunOptions::default()).await?;
if attempt.outcome == Some(Outcome::Confirmed) {
    println!("the device runs {}", attempt.running);
}
# Ok(()) }
```

`attempt.outcome` says how it ended: confirmed, rolled back, refused, stalled and so on, with a reason. The recorder gets the record
at each change.

> [!TIP]
> Keep the attempt id. After a lost connection or a restart of your program, call `run` with the same id: it goes on from the byte
> that the device holds.

If the link already exists, `updates::using(link)` borrows it. If your own service shares that link, give its ids with
`with_table`.

## Sign a release

```rust,no_run
use updates::{Ed25519Key, Manifest, Signed, Version, digest};

# fn sign(product: [u8; 16], key_id: u32) -> Result<(), Box<dyn std::error::Error>> {
let (image_size, image_digest) = digest(std::fs::File::open("app.bin")?)?;
let manifest = Manifest {
    image_size,
    image_digest,
    version: Version::new(1, 4, 0, 0),
    product,          // the 16 bytes that the device has too
    hardware: 1 << 3, // hardware revision 3
    ..Manifest::default()
};
let key = Ed25519Key::from_pkcs8(&std::fs::read("release.pk8")?)?;
std::fs::write("app.manifest", Signed::sign(&manifest, key_id, &key)?.to_bytes())?;
# Ok(()) }
```

If the key is in a key service, sign `manifest.encode()` there and fill a `Signed` yourself.

> [!WARNING]
> Whoever has the private key can put any program on your devices. Keep it where releases are made, and not on the machine that
> sends them. The signing scheme has not had an outside review yet.

## Update a part of the devices first

`rollout` decides who is offered a release: a test group, then a growing share, with a pause and a stop when too many fail.

```rust
use updates::rollout::{Input, decide};

fn offered(input: &Input) -> bool {
    decide(input).offer
}
```

It keeps nothing: your program holds the devices, the groups and the counts.

## From the command line

```sh
cargo run -p tpp-updates --example updates_host -- --port 4001 --device 192.0.2.7:4000 --image app.bin --manifest app.manifest
```

## What has been tested

| Tested | With |
| --- | --- |
| Whole updates, cuts, a bad link, refusals, rollbacks | a device in Rust, in memory |
| Resume after the host or the device was killed, trial, revert | the C device of [runtime-cpp](https://github.com/the-protobuf-project/runtime-cpp/tree/main/updates), over UDP on one computer |
| Manifests and rollout decisions | the shared test vectors |

It has not updated a real board yet.
