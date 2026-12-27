# Link for Rust: design

Status: built and tested: `wire`, `core` with Link's security (spec section 10; it needs an independent review before a product relies on it) and the vector runner (1665 of 1665 vector cases pass with `--all-features`; without the security features 1476 pass and 189 are skipped, 0 fail); the transports memory, UDP and serial and the program layer (publish, subscribe, call, serve, the three streaming shapes, typed functions on a prost codec) behind cargo features; the soak; the interop peer `linkpeer`; the starter in Rust (host, device, generated service code) in `examples/`; the guide `README.md`. Not built: Bluetooth, CAN, MQTT. This file is the plan for the crate `tpp-link` (library name `link`, folder `link`) of runtime-rs, the
Rust runtime of Link, a message link between devices and anything else. The first package builds `wire`, `core` and the vector runner
(steps 1 to 3 of the order of work below); the transports and the program layer are the next package. The design is written from
`spec.md` (sections 1 to 8 and 14), `vectors.md` and `api.md` of the link repository, with the Go runtime (`runtime-go/link`, finished)
as the model for shape and decisions, and `runtime-rs/streams` as the house style. It is a written-from-the-spec runtime, not a port of
the C one. Diagrams are not drawn here (list at the end).

Hand-written files stay at or under 200 lines, so the design is split:

| File | Holds |
| --- | --- |
| `DESIGN.md` | the crate layout, the decisions, features, the order of work, the open questions |
| `docs/design-core.md` | what Rust changes in the core: the listener, borrowing, time, errors, `no_std` |
| `docs/design-api.md` | the program layer: `Link`, typed calls, streams, Connect and Use, errors, events |
| `docs/design-tests.md` | the test plan: unit, vectors, interop, fuzzing, gates |
| `docs/vector-status.md` | the table of the shared vectors, written by the test run |

## Crate layout

Package `tpp-link`, folder `link`, `[lib] name = "link"`, in the Cargo workspace of runtime-rs. Names follow `streams`: modules in
`src`, each folder with a `mod.rs`, one module and one Cargo feature for each transport (as `streams::drivers`), errors in `error.rs`.

| Module | What it is | Imports |
| --- | --- | --- |
| `wire` | Pure byte functions: CRC-32 trailer, COBS, the stream splitter, varints, packets (HELLO, DATA, ACK), message headers, drop reasons | `alloc` |
| `core` | The state machine of spec sections 3 to 8 and 14: no clock, no thread, no I/O. Driven by `receive`, `tick`, `poll_send` with explicit time | `wire` |
| `error` | `Error`, the local results of the C contract with their numbers; `Status` of a call | none |
| `transport` | The `Transport` trait, `Facts`, `Event`, `Check` for required facts (next package, feature `std`) | `core`, `tokio` |
| `link` | The contract type `Link`, `Topic`, `Method`, typed calls, streams, `Codec`, `Config`, events (next package) | `core`, `transport` |
| `udp`, `serial`, `can`, `bluetooth` | One transport each, each behind the feature of its name (next package) | `link`, `transport` |
| `codec` | `Raw`, `Json` (feature `json`), `Prost` (feature `protobuf`) (next package) | `link` |

Tests that are not unit tests: `tests/vectors/` (the runner of the shared vectors, a test target of its own), `tests/wire_*.rs`.
The vectors are copied into `testdata/vectors` with `SHA256SUMS`; `tools/sync-vectors.sh` copies and rewrites the list.

Rules of the tree:

1. Imports go one way: `wire` <- `core` <- `transport` <- `link` <- the transports. `core` never names `link`.
2. `wire` and `core` read no clock, start no thread, do no I/O and have no dependency. They are the part the vectors drive.
3. A transport module is a feature. A serial program does not build Bluetooth: `bluetooth` is the only module with a third-party stack.
4. `#![forbid(unsafe_code)]` in the crate root, as far as the platform allows. `wire` and `core` need no `unsafe`. A transport that must
   reach the OS (a termios call, a CAN socket) goes through a safe crate (`rustix`, `nix`); if none fits, only that module relaxes the
   rule (`#![deny]` there, one `#[allow(unsafe_code)]` per call, each with a reason), and the report says where.
5. Every public item has a doc comment (`#![warn(missing_docs)]`, an error in CI through `-D warnings`).

## The decisions

| # | Decision | Why |
| --- | --- | --- |
| 1 | `wire` is pure bytes; `core` is a pure state machine with no I/O, no clock and no thread | The vectors drive the core exactly as the C, Kotlin and Go cores are driven |
| 2 | `wire` and `core` are `#![no_std]` with `alloc` | Link is for devices; the pure part must build for an ESP32 or a Cortex-M; see `docs/design-core.md` |
| 3 | The core is synchronous. The program layer is async on tokio, as `streams` is | One owner task per link, as the Go owner goroutine; `streams` already pulls tokio into the workspace |
| 4 | `Link` is one concrete, cloneable handle, not a trait object | There is one implementation (an owner over a core); the transports vary below it, by trait |
| 5 | Connect owns its transport, Use borrows it, both return `Link` | As `runtime-go` and `streams`; the Rust names are `connect` and `using` (`use` is a keyword) |
| 6 | Each transport is a module behind its own feature | `serial` does not pull Bluetooth |
| 7 | Stream window default 4; `program::STREAM_WINDOW_OFF` turns streaming off | As Kotlin and Go. The core reads 0 as off, so the program layer reads a `stream_window` of 0 as `DEFAULT_STREAM_WINDOW` and the sentinel as 0 |
| 8 | The 189 cases that need security run only with the features `provider` and `test-hooks`; otherwise they are skipped by name and counted | 1476 + 189 = 1665 without them, 1665 with them; the design is in `docs/security.md` |
| 9 | Dropping a future is cancelling it | A dropped `call` sends one CANCEL, the Rust form of the cancelled context of Go |
| 10 | Vectors are data in `testdata/vectors`, read at run time | No `include_str` of 2.3 MB; the sha256 list catches a changed file |

## The second package: what was built

| Part | Where | Tested by |
| --- | --- | --- |
| The queue of refused sends, by the rule of spec 7.7 | `src/program/lanes.rs`, `exec.rs` | `lanes_tests.rs`, `tests/program_stream_lane.rs` |
| Streaming calls, caller and server, credit, END, cancel, deadline, STREAM_FAILED | `src/program/stream.rs`, `served.rs`, `route.rs` | `tests/program_streams.rs`, `program_stream_end.rs`, `program_stream_fail.rs` |
| Subscriptions: many on a topic, all or none for an acknowledged message | `src/program/registry.rs` | `tests/program_subs.rs` |
| Codecs (`Raw`, `Prost` behind `protobuf`) and the typed functions | `src/codec`, `src/program/typed` | `tests/program_typed.rs` |
| The soak over the mild and harsh profiles, with a watchdog | `tests/soak` | itself: `LINK_SOAK_SEED`, `LINK_SOAK_PLAN=standard` |
| The interop peer, lockstep and real time over UDP; `--key`, `--key-id`, `--wrong-key` for a protected peer (lockstep only) | `src/bin/linkpeer` | `tests/interop_peer.rs`, `interop_peer_rt.rs`, `interop_peer_sec.rs`; `LINK_GO_PEER` adds the Go peer |
| The protection in the program layer: `Options::security`, `connect_with`, `using_with` | `src/program/options.rs`, `start.rs` | `tests/program_security.rs` |

The peer has no bad link of its own (`--bad` exits with 2): run the orchestrator with `--profile none` in real time, as for the Go peer.

## Features

| Feature | Adds | Dependencies |
| --- | --- | --- |
| `std` (default) | `std::error::Error` bridges, the layers above `core` | none for this package |
| `tokio` | `transport`, `link`, the owner task (next package) | `tokio`, `futures`, `async-trait` (in the workspace) |
| `udp` | UDP transport, `connect`, `using`, `listen` | `tokio` |
| `serial` | tty transport (macOS and Linux), COBS frame, CRC | `tokio`, `rustix` or `nix` |
| `can` | SocketCAN (Linux); SLCAN over `serial` (macOS) | `serial`, `rustix` or `nix` |
| `bluetooth` | BLE central, GATT profile of spec 4.6 | `btleplug` (not on this machine, see open question 5) |
| `json`, `protobuf` | `Json` codec (id 5), `Prost` codec (id 1) | `serde_json`, `prost` (in the workspace) |
| `live-tests` | tests that need a device or a peer process | none |

This package builds only `std`. Features of the next package are listed so the manifest of the first one leaves room.

## Errors

`Error` is one `Copy` enum with the 12 local results of the C contract (WOULD_BLOCK -1 to UNSUPPORTED -13), `code()` and `name()`; it
implements `core::error::Error`. A call that sends nothing returns `Err(Error)`; OK is `Ok(())`. `Status` is the `google.rpc.Code` of a
finished call. The program layer adds `LinkError` (a status with its detail bytes, closed, a transport failure, a codec failure) and
keeps the local results reachable with `matches!`. Errors are values: no `panic` on input, wire and core never `unwrap` a byte of the peer.

## Test plan (summary)

See `docs/design-tests.md`. The gates of this package: every vector passes with `--all-features` (1665 of 1665; 1476 and 189 skipped by name without the security features, 0 fail);
`wire` has unit tests and a deterministic fuzz; `cargo clippy --all-targets -- -D warnings`; `cargo fmt --check`; no hand-written file
over 200 lines. Interop with the C peer and the transports come with the next package.

## The order of work

1. This design. 2. The skeleton, `wire` with its tests, the vector runner, the wire-level vector file (`frame`). 3. `core`, file by file,
until every non-security case passes; `docs/vector-status.md`. 4. (next package) `transport`, `link`, `udp`, `serial`, the interop peer.

## Open questions, each with a recommendation

| # | Question | Recommendation |
| --- | --- | --- |
| 1 | `Link` as a trait object (as `streams::Manager`) or one concrete type? | Concrete. The typed calls are generic, a trait with generic methods is not object safe, and there is one implementation |
| 2 | `connect` and `using`, or `connect` and `from_socket` per transport? | `connect` and `using`, the same two words in every transport module; the argument type says what is borrowed |
| 3 | The runner of the vectors lives in `tests/vectors`; the interop peer needs it too | Move it behind a `testing` feature (as `tpp-telemetry` does) when the peer is built; until then keep it out of the public API |
| 4 | Record the crate in `release-please-config.json` and `dependabot.yml`? The brief names only the workspace members, the CI matrix and the docs input | Yes, in the pull request that carries the first release. The CI matrix reads `cargo metadata`: nothing to add |
| 5 | Bluetooth: `btleplug` is not in the offline registry | Confirm version, licence and size, then add it behind `bluetooth` in a nested crate if it must not reach `Cargo.lock` of a serial program |
| 6 | Counting allocator test (no allocation in `receive` of a DATA, as Go tests it) needs `unsafe` in the test crate | Leave it to a test crate of its own that is not under `forbid(unsafe_code)`, or test it with a debug counter in `core` |
| 7 | Cancel by the 16 bit call id of `core` or by a `CallId` newtype in the program layer? | Newtype `CallId(u16)` above `core`; `core` keeps the number the vectors use |
| 8 | MSRV is the workspace's 1.99; `core::error::Error` needs 1.81 | Nothing to do: noted so a lower MSRV is not chosen later |

## Diagrams wanted (not drawn here)

Brand-kit SVGs with their `.diagram.ts` in `link/docs/assets`, drawn through the diagram maker when the README is written: the layers
(wire, core, link, transports); the owner task with its channels; the open path of a session; a call with its deadline and cancel; credit
and consume on a stream.
