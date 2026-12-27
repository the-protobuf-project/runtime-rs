# Link security in the Rust core: design note

Status: design of runtime-rs work for link#19 (spec side: link#18), written 2026-12-28. The code follows this note step by step; where the code differs, the note is changed in the same commit. Models: the C core's note (runtime-cpp, docs/security.md) and the Kotlin core's note, both written from the same spec this week; this one is written again from spec.md sections 3.4, 3.7, 8.5 to 8.7, 10 and 13, not translated.

**An independent review is needed before a product relies on any of this** (spec.md section 10, first paragraph). Nothing here has had one, and nothing in this package is called secure. What is Link's own and needs the review first: the prologue, the SEALED packet, the replay window, the plain packets of the handshake, and the glue of the state machine below.

## 1. Rules of this work

- Link writes no cryptography. X25519, ChaCha20-Poly1305, SHA-256, HMAC-SHA-256, the random generator, the constant-time compare and the wipe are called through the trait `Crypto`, which the application supplies. `wire` and `core` stay `no_std` + `alloc` and name no crypto crate. The core holds the Noise state machine (MixHash, MixKey, MixKeyAndHash, EncryptAndHash, DecryptAndHash, Split, HKDF built from the trait's HMAC) and Link's framing of spec.md section 10.
- A provider over crates is a module of its own (`provider`) behind the cargo feature `provider`; nothing in the core depends on it.
- Off by default. A `Core` that never calls `enable_security` is an off side: every byte, counter and event is as before this work, and the 154 tests of before stay as they are. The four security counters are not in `Counter` (they are `SecurityCounter`, read with `Core::security_counter`), so the 35 counters, `Counters` and `COUNTER_NAMES` do not change. There is no way to be "opportunistic" (spec.md 10.2).
- Never plain by accident. A required side never sends or accepts a plain SETUP, message, PING or CLOSE (spec.md 3.7). A crypto fault at run time refuses the handshake or loses the session; nothing falls back. `enable_security` refuses a core that is not CLOSED and a second call.
- Keys: the application supplies them through `KeyLookup`; Link stores none, logs none, and wipes its copy after use, through `Crypto::wipe`.

## 2. Files and features

| Part | Where |
|---|---|
| `Crypto`, `CryptoError`, `KeyPair`, `KeyLookup`, `Security`, `SecurityError`, `SecurityCounter` (public) | `src/core/security/` (`crypto.rs`, `config.rs`) |
| Noise: HKDF, symmetric state, the NNpsk0 handshake object (public as `core::noise`, so that its vector can run) | `src/core/security/noise*.rs`, `hkdf.rs` |
| Link's framing: prologue, SECURE messages, SEALED packets, replay window, plain rules, state per link | `src/core/security/` (`prologue.rs`, `replay.rs`, `state.rs`, `handshake.rs`, `sealed.rs`, `plain.rs`) |
| Provider on `ring`, `curve25519-dalek`, `zeroize` | `src/provider/`, feature `provider` |
| Hook for the vector step `send_counter` | feature `test-hooks`, `Core::set_send_counter`; no product enables it |
| Tests | `tests/security_*.rs`, `tests/noise_vector.rs`, `tests/provider_primitives.rs`, the vector runner (`tests/vectors`) |

Hooks in old files, each a no-op when `Core::sec` is `None`: HELLO (SECURE bit, the peer's nine bytes), `establish`, `rx` (type 3, the PLAIN rule), `tx` (sealing, the CLOSE), channel 0 (opcode 3, the SETUP gating, the note), the packet size (minus 21), `set_mtu` (the floor), the session-lost procedure, events, causes and statuses.

## 3. The trait

`Crypto: Send` has: `generate_keypair` (private and public X25519 value; the only place where randomness enters), `dh(private, public)`, `sha256(a, b)`, `hmac_sha256(key, a, b)` (two parts, any key length), `seal(key, nonce, aad, buf)` (plain text in, ciphertext and 16-byte tag out, in the same `Vec`), `open(key, nonce, aad, buf)` (the other way), `equal` (constant time) and `wipe`. Errors: `CryptoError::Failed` (a fault that is neither of the next two: the random source, an internal error), `Auth` (`open`: the tag failed), `Rejected` (`dh`: the library refused the value). The core makes the all-zero check of the X25519 result itself, with `equal` (spec.md 10.3). A provider whose random source is missing refuses to be built (spec.md 10.2), so security cannot be enabled on it.

## 4. Configuration

`Security { crypto: Box<dyn Crypto>, key_id: u8, keys: Box<dyn KeyLookup> }`, built with `Security::new`. `Core::enable_security(Security) -> Result<(), SecurityError>` is called after `new` and before the first `transport_up`; it makes the side required, and nothing else does. `Config` and `Facts` do not change (`Config` is `Clone + Eq`, a box of a trait is neither). The vector keys `security=required key_id=N keys=ID:KEY,...` map to it in the runner. The program layer takes the same value (section 12).

## 5. Where the handshake sits

HELLO is untouched except bit 1 (SECURE) of the capabilities byte, and the core keeps the nine bytes of the peer's HELLO that the prologue binds (byte 1 and bytes 10 to 17), frozen at ESTABLISHED. `Core::establish` runs `sec_established` instead of queueing the SETUP at a required side:

1. the peer's SECURE bit 0: SECURITY_DIFFERS once (a hint);
2. role: the larger my_nonce is the Noise initiator;
3. unit floor (min(usable, peer max_packet) below 41): do not start, `secure_refused`, SECURITY_REFUSED(TOO_LARGE); the answer to a SECURE message of the peer is TOO_LARGE;
4. initiator only: the key for its own key_id; none: do not start, UNKNOWN_ID. Then the key pair is asked for once and message 1 is built (the Noise write runs once, a resend is the same bytes) and queued on channel 0 as opcode 3 with ACKREQ in the control buffer. The responder queues nothing.

SECURE messages use the ordinary channel 0 paths (admission with the 64-byte limit, final ACK, retransmission, BUSY resend, the 9-send rule). The completion of opcode 3 runs the checks of spec.md 10.3 step 2 in order. The responder builds message 2 and splits before it answers; the initiator splits on message 2. The SETUP (seq 1) is queued when the side is keyed and its own SECURE message has final ACK OK, whichever comes last; a side with `secure_refused` queues none.

## 6. State per link

`SecState` (one box, `None` for an off side): the crypto and the key lookup, the key_id, the role, `refused`, the status of a side that did not start, `keyed`, the send key and counter, the receive key, the replay window (highest counter and a 64-bit map), the Noise object during the handshake, the flags `sent1`, `own_acked`, `setup_queued`, the note of spec.md 3.7 and the flag "this packet arrived plain", the four counters, the scratch buffer that a SEALED packet is opened into (the input of `receive` is read only). The session-lost procedure wipes and clears all of it; a local close keeps the send key until the CLOSE is taken, then wipes it. `Drop` wipes everything through the crypto it owns.

## 7. Key lookup

`KeyLookup::key(key_id) -> Option<[u8; 32]>` is called by the initiator for its own key_id and by the responder for the key_id of message 1, only while a handshake is run; the copy is wiped after MixKeyAndHash. A missing key is UNKNOWN_ID (responder: the answer; initiator: it does not start). A closure of that type is a `KeyLookup`. The lookup must not call into the link.

## 8. Errors, events, counters

Status AUTH (8) joins the ACK statuses; events SECURITY_REFUSED (13, argument the status) and SECURITY_DIFFERS (14); cause SECURITY (7); counters PLAIN, NO_KEYS, REPLAY, AUTH. A SECURE message answered AUTH is counted in AUTH. A crypto fault: responder, UNSUPPORTED and `secure_refused`; initiator building message 1, it does not start (UNSUPPORTED); initiator on message 2, UNSUPPORTED; sealing, the session is lost with cause SECURITY inside the call, no packet; opening, a drop as AUTH, nothing marked. Nothing is sent plain because of a fault.

## 9. SEALED packets

Receive: type 3 at an off side stays BAD_TYPE before the CRC. At a required side it passes steps 1 to 4 of spec.md 3.5, and the nine checks of 3.7 run in order; the inner packet is parsed from step 5 on and goes on as if plain, without the PLAIN rule. A plain DATA or ACK packet at a required side meets the PLAIN rule first. Send: a packet is built as today, classified, and sealed unless it is a HELLO, a SECURE message or an ACK of a SECURE message; a side that is not keyed sends nothing else. The packet size of a message that travels sealed is the packet size minus 21; the counter is taken when the packet is taken; FFFFFFFF is never used.

## 10. Wiping

Secrets live in `[u8; 32]` arrays and are wiped through `Crypto::wipe` when they are dead: the pre-shared key after MixKeyAndHash, the temporary keys of HKDF, the DH result after MixKey, the private ephemeral value, the chaining key and cipher key after Split, both cipher keys at refusal, session loss, close and drop. `provider` wipes with `zeroize`. The core cannot prove that no copy is left in registers or in moved values; that is for the review.

## 11. Provider

X25519 with a chosen private key (the vectors need fixed ephemeral keys): `curve25519-dalek` 4.1.3 (BSD-3-Clause), `MontgomeryPoint::mul_clamped` and `mul_base_clamped`. `ring` 0.17.14 (its own licence, ISC-style) has X25519 only with a key that it generates, so it gives ChaCha20-Poly1305, SHA-256, HMAC-SHA-256, the system random source and the constant-time compare. `zeroize` 1.9.1 wipes. All three are in Cargo.lock and the registry cache; nothing was downloaded. The provider checks the random source when it is made and refuses otherwise.

## 12. Program layer and interop

`program::Options` has `security(Security)`, and `connect_with` and `using_with` take it (`connect` and `using` are as they were, a plain link). `LinkError::Security` is the refusal of `enable_security`. The events of section 8 are the `Event` values of `Link::events` (`SecurityRefused` with the final ACK status, `SecurityDiffers`, `Lost` with the cause `Security`); a refused handshake leaves the session ESTABLISHED, so `wait_open` keeps waiting until the link ends, and a program gives it a timeout. The peer binary `linkpeer` takes `--key HEX64`, `--key-id N` and `--wrong-key` and prints `event SECURITY_REFUSED STATUS`, `event SECURITY_DIFFERS 0` and `event LOST 7` as docs/interop.md says; without the feature `provider` it exits with 2 on `--key`, and with `--udp` it takes none of the three.

```rust,ignore
let keys = |id: u8| (id == 7).then_some(KEY); // KEY: [u8; 32], the pre-shared key
let options = Options::new().security(Security::new(Provider::new()?, 7, keys));
let link = connect_with(transport, config, options)?;
// A refused handshake is an Event SecurityRefused on link.events(); the session never opens.
```

## 13. Test plan

1. Primitives through the trait against RFC 7748 (6.1), RFC 8439 (2.8.2), RFC 4231, RFC 5869 and FIPS 180 SHA-256, the values copied from the Mbed TLS test data (`tests/suites/*.data`), the file named in each test.
2. The Noise object alone against `vectors/noise` (messages 1 and 2 byte for byte, the handshake hash, the four transport messages) before Link's handshake uses it.
3. The vector runner: link keys, steps `ephemeral` and `send_counter`, events, counters; `security.linkvec` and `security_streaming.linkvec`, cases, passed, failed, skipped per file; `docs/vector-status.md` has the table.
4. Negative tests over the memory pair (two cores and a wire that the test can change), the list of the C and Kotlin tests: wrong key, unknown key id, every changed byte of a HELLO and of both SECURE messages, replayed, reordered and changed SEALED packets, an all-zero X25519 result at each side, a failing provider at each step (10.3), downgrade (10.6), the unit floor of 41, required against off in both roles. Each checks that nothing leaves plain but a HELLO, a SECURE message and an ACK of channel 0.
5. The program layer over the memory transport and the peer binary against the C peer, by hand.

## 14. State

Built and tested: the trait and the provider (nine primitive tests), the Noise object (the cacophony entry passes byte for byte, in `tests/noise_vector.rs`), the handshake and SEALED packets in the core, and the vector runner: `security.linkvec` 196 of 196 and `security_streaming.linkvec` 2 of 2 with `--all-features`; `docs/vector-status.md` has the table. The negative tests over the memory pair are in `tests/security_handshake.rs`, `security_sealed.rs`, `security_faults.rs` and `security_modes.rs` (a harness in `tests/common/sec.rs` checks every unit that a required side sends, and `tests/common/faulty.rs` fails the interface on demand). The program layer is `tests/program_security.rs` (two protected links over the memory wire open and carry a call and an acknowledged publish; a wrong key and a plain peer never open and the events say why), and the peer options are `tests/interop_peer_sec.rs` (the exit code 2 cases, two protected peers, a wrong key, one side off). By hand, with the C peer and orchestrator of runtime-cpp that were built on 2026-12-28 after its protected-peer commit (no Bazel was run), against `linkpeer --key`: protected lockstep mild and harsh, both ways round (C as A and Rust as A), 3 seeds of 500 messages at `--mtu 64`, all passed; harsh with `--restarts 1`; `--scenario all` protected both ways, 22 of 22; `sec-wrong-key` and `sec-one-side-off` in every order, all passed; the lockstep runs with a wrong key and with one side off ended as they must (exit 1, a FAIL line); `--streams` mild and harsh protected; a protected Rust pair on `reorder-heavy`. Not run: over UDP (the real-time profile takes no key), hardware.

Where the code made a choice that the spec leaves to the runtime:

- The files of `src/core/security/` are `config`, `crypto`, `exchange` (the three Noise sequences of the handshake and their status answers), `handshake` (what each outcome means to the session), `hkdf`, `noise`, `noise_sym`, `opened` (the receive checks of 3.7), `plain` (the PLAIN rule, enabling, the hooks of a local close), `prologue`, `replay`, `sealed` (what is taken: plain, sealed or dropped), `state`.
- A taken packet is classified from its own bytes (type, channel and kind in byte 1, the progress bit): a DATA packet is plain only when channel 0 carries kind 3; a final ACK of channel 0 is plain when the note is set, a progress ACK when the channel 0 slot holds a SECURE message; a side that is not keyed sends only those and ACKs of channel 0, and drops (takes and loses) every other packet.
- Admission of a SECURE message at step 4 of 5.4 decides "expected": the status of a side that did not start, else UNSUPPORTED when this side is refused, keyed, sees it sealed, or is an initiator that has not taken message 1. An answer TOO_LARGE, UNKNOWN_ID, MALFORMED or AUTH to a SECURE message is a refusal; UNSUPPORTED is a refusal only when the checks of the completion gave it.
- `ping` at a required side that is not keyed returns NOT_OPEN: its message would be plain, and the control buffer holds a SECURE message or the SETUP.
- `Core::is_protected` says whether a core is required and keyed; `Core::set_send_counter` exists only with `test-hooks`.
- After a failed read, the Noise object is wiped by its caller (`Handshake::clear`); the object is never used again.
