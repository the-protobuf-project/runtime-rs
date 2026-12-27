# Link for Rust: the test plan (d)

## The vector runner

`tests/vectors/` is a test target of its own (`main.rs` and modules of at most 200 lines each): it parses the format "linkvec 1" of
`vectors.md` and runs each case against a `Core` with a recording listener and a fake clock. It runs all 16 files (1665 cases). Parts: the
lexer and parser (link lines, macros, steps, checks, the function cases `crc`, `cobs_encode`, `cobs_decode`), the case builder (every link
key, 0 meaning default; the handler result MALFORMED maps to INVALID_ARGUMENT), the step runner (`now`, `clock`, `up`, `down`, `set_mtu`,
`rx`, `tx`, `publish`, `call`, `cancel`, `reply`, `ping`, `close`, `nonce`, `on_message`, `on_request`, `item`, `end`, `ritem`, `consume`, `on_item`) and
the checks (`got`, `state`, `count`, `deadline`). The two steps of security (`ephemeral`, `send_counter`) parse and mark the case as needing
security. A case with `security=required` is skipped by name and counted.

One test per file (`cargo test -p tpp-link --test vectors`), and one that adds them up, prints the table (cases, passed, failed, skipped,
why) and checks the total: 1665 cases, 1476 passed, 0 failed, 189 skipped. With `LINK_VEC_REPORT=1` the run writes
`docs/vector-status.md`. The vectors are read from `testdata/vectors` after the sha256 list is checked (a missing, changed or unlisted
file fails the test), or from the folder in `LINK_VECTORS`.

The two cases of `security.linkvec` that end in a SETUP_TIMEOUT restart and have no nonce line (`off_a_peer_required`, `off_b_peer_required`)
are the defects the Go runner already names; the Rust runner queues 5566AA01 for them, in a table of its own, and the status file lists them.

## Levels

| Level | What | Where |
| --- | --- | --- |
| wire | CRC check value `CBF43926` against a bitwise reference written in the test, COBS round trips and the canonical form, the splitter on split input, varints (minimal, maximal, bad), packets and headers round trip, every drop reason | `tests/wire_*.rs` |
| wire, fuzz | a deterministic generator (xorshift, fixed seeds) feeds random and mutated bytes to every parser: never a panic, a round trip when it accepts, the splitter gives the same frames for any split of the input | `tests/wire_fuzz.rs` |
| core | the vectors; scripted tests that are not vectors: the counters add up, `next_deadline` is exact, two cores talk to each other over a lossless wire | `tests/vectors`, `tests/core_pair.rs` |
| link | two links over a memory transport: publish, subscribe, call, deadline, cancel, serve, the 3 stream shapes, session loss, close in every state (next package) | next package |
| bad link | 10,000 messages over a memory transport with drop, repeat, reorder, delay, corrupt from a seed (next package) | next package |
| interop | the peer of `interop.md`: lockstep with the C peer in both roles, then real time over UDP (next package; the orchestrator is in runtime-cpp and is not run here) | next package |

## Gates

`cargo fmt --check`; `cargo clippy --offline -p tpp-link --all-targets -- -D warnings`; `cargo test --offline -p tpp-link`; no hand-written
file over 200 lines (the copied vectors are data and are not counted); `cargo doc` with `-D warnings`; the docs generator check. Build
output of the crate is removed after each step to keep the disk free: `CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0
CARGO_PROFILE_TEST_DEBUG=0`.

## What stays for later

Security (spec section 10: SEALED, Noise, four counters, three drop reasons; the core keeps room for them); bare-metal build check (no target
installed here); the counting-allocator test (open question 6); soak runs; hardware.
