# Link examples

[Link guide](../README.md)

The starter: the Thermometer service of `examples/starter` in the link repository (a topic, a call
and a server stream), with a host and a device written on the code that `protoc-gen-link` makes
for the target rust. It is the Rust twin of `runtime-go/link/examples` and of the C starter of
runtime-cpp.

| Path | What it is |
| --- | --- |
| `starter_host.rs` | The program: `starter_host LOCAL_PORT REMOTE_PORT [REMOTE_HOST]` runs eight phases over UDP and writes the `host: ...` lines of the Go host and the C host. Exit code 0 passed, 1 failed, 2 usage, 4 local port taken |
| `starter/host` | The eight phases: the session, three readings, the interval, its edges, a replay with a slow consumer, the refusals, a cancel, a deadline |
| `starter/device` | A device on the generated code of the role device: the ring of 60 readings, the publishing, `ConfigureReporting` and `ReplayReadings` |
| `starter/generated` | The files of `protoc-gen-link` for the roles host and device, kept as copies |
| `starter/acme.rs` | The payload messages, as prost types written by hand |

```bash
cargo run -p tpp-link --features program,udp,protobuf --example starter_host -- 4001 4000
cargo test -p tpp-link --all-features --test starter
```

The host expects a device on `127.0.0.1:4000` that sends to port 4001: the C device of runtime-cpp
(`starter_device 4000 4001`), its C++ device, or the Go one. The scripts of the C starter
(`run_starter_go_cross.sh` with `TPP_STARTER_GO_HOST` set to the binary) check the transcript of
this host line by line, as they do for the Go host.

## The service code

`starter/generated/{host,device}` hold `link_table.rs` and `acme/thermo/v1/thermometer_link.rs`,
what the plugin writes with `target=rust,config=link.yaml,api=service,role=host` (or `device`) for
`examples/starter`. The test `golden` compares each file, byte for byte, with the golden file of
the plugin (`plugin/tests/cases/rust_starter_host` and `rust_starter_device`) and prints the `cp`
that makes them equal. It looks for the link repository in `embedded/link` or `link` of a parent
folder, or at `TPP_LINK_REPO`; without it the test says SKIPPED and compares nothing, and
`TPP_LINK_REQUIRE=1` makes that a failure.

## The payload types

The messages are prost types written by hand in `starter/acme.rs`, in the place where prost-build
would put them (`crate::acme::thermo::v1`), because the generated service code names them so. The
test `payload` reads the descriptor set `examples/starter/thermo.binpb` of the link repository and
checks that the package has exactly these seven messages, and that each has the field numbers and
types of its type here, by encoding a value with prost and decoding it with the descriptor.

## One call with another deadline

A generated member calls with the deadline of its method. The last phase of the host needs a
shorter one, so it calls `call_server_stream` with the method's constants and its own deadline:

```rust
let method = Method { deadline: Duration::from_millis(1500), ..REPLAY_READINGS_METHOD };
let stream = call_server_stream(&*link, method, Prost, &request).await?;
```
