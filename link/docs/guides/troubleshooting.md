# Troubleshooting

Common errors and their fixes. The texts were seen on macOS.

## Build

| You see | Why | Fix |
| --- | --- | --- |
| `error: the crate `tpp-link` could not be found in registry index.` | Nothing is published | Use a path dependency: see [Install](install.md#get-the-library) |
| `warning: unused workspace dependency `config`` (also `opentelemetry-http`, `streams`) | The root `Cargo.toml` lists crates that no member uses | Ignore it. It is not from Link |
| `Could not find `protoc`` (a panic in `build.rs`) | `prost-build` needs `protoc` | Install it, or set `PROTOC` to its path |
| `cargo build -p tpp-link --no-default-features` fails with 6 errors in `codec` | The `no_std` build does not compile yet | Build with the default features |

## Generator

| You see | Why | Fix |
| --- | --- | --- |
| `protoc-gen-link: program not found or is not executable` | The plugin is not on `PATH`, or not built | [Build the plugin](install.md#build-the-plugin) |
| `--link_out: nothere.yaml: no such file` | The `config=` path is wrong | Give the path of `link.yaml`, relative to where you run `protoc` |
| `--link_out: link.yaml line 4: services[].rust_name must be an upper camel case Rust identifier` | A rule of `link.yaml` is wrong. The plugin names the line | Fix that line |

## Running

| You see | Why | Fix |
| --- | --- | --- |
| `link: NOT_OPEN` | A call or publish before the session is open, or while it is lost | `wait_open().await` first, with a timeout. Retry after the `Open` event |
| `Error: Elapsed(())` from a `timeout` around `wait_open` | The peer is not there, or a protected link was refused | Start the peer. Compare the keys. Read the events |
| `link: call ended with status 12` | UNIMPLEMENTED: the peer has no handler for that method, no subscriber for an acknowledged topic, or dropped the guard of `serve` | Serve or subscribe on the peer, and keep the guard in a variable |
| `link: call ended with status 4` | DEADLINE_EXCEEDED: no answer within the deadline of the method | Raise the deadline, or look at the peer |
| `link: UNKNOWN_ID` | The id is not below the count of names the link agreed | Raise `names_count` on both sides, or use `link_table::config` |
| `link: INVALID_ARGUMENT` | A channel outside 1 to `channels` - 1 (the default is 4 channels), or another value the core refuses | Raise `Config.channels`, or use channel 1 to 3 |
| `link: TOO_LARGE` | The payload is above `max_message` (1024 by default) | Raise `Config.max_message` on both sides |
| `link: the method already has a handler` | A second `serve` of one id | Keep one guard for each method |
| `link: closed` | The link was closed | Make a new link |
| `link: channels is not 1..16` | A `Config` value is out of range. The text names it | Fix the value |

## Transports

| You see | Why | Fix |
| --- | --- | --- |
| `link/udp: Address already in use (os error 48)` | The local port is taken. The number is 98 on Linux (not tried) | Another program, or an earlier run, holds the port |
| `link/udp: unit size 10 outside 24..1400` | `mtu` out of range | Use 24 to 1400 |
| `link/udp: invalid socket address` | The address is not `host:port` | Write an IP address and a port |
| `link/serial: No such file or directory (os error 2)` | The tty does not exist | Check the device name |
| `link/serial: packet size 5 outside 20..65535` | `mtu` out of range | Use 20 to 65535 |

More: [Troubleshooting of the link repository](https://github.com/the-protobuf-project/link/blob/main/docs/guides/troubleshooting.md).
