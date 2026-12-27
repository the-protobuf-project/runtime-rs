# Link for Rust: the test plan (d)

## The vector runner

`tests/vectors/` is a test target of its own (`main.rs` and modules of at most 200 lines each): it parses the format "linkvec 1" of
`vectors.md` and runs each case against a `Core` with a recording listener and a fake clock. It runs all 16 files (1665 cases). Parts: the
lexer and parser (link lines, macros, steps, checks, the function cases `crc`, `cobs_encode`, `cobs_decode`), the case builder (every link
key, 0 meaning default; the handler result MALFORMED maps to INVALID_ARGUMENT), the step runner (`now`, `clock`, `up`, `down`, `set_mtu`,
`rx`, `tx`, `publish`, `call`, `cancel`, `reply`, `ping`, `close`, `nonce`, `on_message`, `on_request`, `item`, `end`, `ritem`, `consume`, `on_item`) and
the checks (`got`, `state`, `count`, `deadline`). The two steps of security (`ephemeral`, `send_counter`) feed the provider of the case (`secrun.rs`):
`ephemeral` pushes a private key on the queue of the key-pair source, `send_counter` calls the test hook. A case with
`security=required` runs when the features `provider` and `test-hooks` are on (`--all-features`) and is skipped by name and counted otherwise.

One test per file (`cargo test -p tpp-link --test vectors`), and one that adds them up, prints the table (cases, passed, failed, skipped,
why) and checks the total: 1665 cases; 1665 passed with the security features, or 1476 passed and 189 skipped without; 0 failed. With `LINK_VEC_REPORT=1` the run writes
`docs/vector-status.md`. The vectors are read from `testdata/vectors` after the sha256 list is checked (a missing, changed or unlisted
file fails the test), or from the folder in `LINK_VECTORS`.

## Levels

| Level | What | Where |
| --- | --- | --- |
| wire | CRC check value `CBF43926` against a bitwise reference written in the test, COBS round trips and the canonical form, the splitter on split input, varints (minimal, maximal, bad), packets and headers round trip, every drop reason | `tests/wire_*.rs` |
| wire, fuzz | a deterministic generator (xorshift, fixed seeds) feeds random and mutated bytes to every parser: never a panic, a round trip when it accepts, the splitter gives the same frames for any split of the input | `tests/wire_fuzz.rs` |
| core | the vectors; scripted tests that are not vectors: the counters add up, `next_deadline` is exact, two cores talk to each other over a lossless wire | `tests/vectors`, `tests/core_pair.rs` |
| link | two links over a memory transport: publish, subscribe, call, deadline, cancel, serve, the 3 stream shapes, close; a unary handler dropped when its call ends | `tests/program_*.rs`, `tests/program_unary_end.rs` |
| bad link | 10,000 messages over a memory transport with drop, repeat, reorder, delay, corrupt from a seed | `tests/soak` |
| interop | the peer of `interop.md`: lockstep with the C peer in both roles, then real time over UDP (the orchestrator is in runtime-cpp; the tests here run two Rust peers, and the Go peer with `LINK_GO_PEER`) | `tests/interop_peer*.rs` |
| security | primitives against published vectors, the Noise object against the cacophony entry, the handshake and SEALED packets over the memory pair (wrong key, altered bytes, replay, failing interface, downgrade, unit floor), the program layer, and the protected peer | `tests/primitives`, `noise_vector.rs`, `security_*.rs`, `program_security.rs`, `interop_peer_sec.rs` |
| starter | the host of the starter against a Rust device over the memory transport; the generated copies against the golden files of the plugin; the payload types against the descriptor set | `tests/starter` |

## Gates

`cargo fmt --check`; `cargo clippy --offline -p tpp-link --all-targets -- -D warnings`; `cargo test --offline -p tpp-link`; no hand-written
file over 200 lines (the copied vectors are data and are not counted); `cargo doc` with `-D warnings`; the docs generator check. Build
output of the crate is removed after each step to keep the disk free: `CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0
CARGO_PROFILE_TEST_DEBUG=0`.

## What stays for later

A review of security by someone who did not write it (spec section 10); bare-metal build check (no target
installed here); the counting-allocator test (open question 6); soak runs; hardware.
