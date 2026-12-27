# Link for Rust: the core and what Rust changes (b)

The core follows the Go core file by file in what it decides (sections 3 to 8 and 14 of the spec) and differs only where the language
forces it. This file lists the differences. Both cores pass the same 1665 vectors (1476 without security).

## The shape

```rust
pub struct Core<L: Listener> { /* tables sized at new, nothing grows on the receive path */ }
impl<L: Listener> Core<L> {
    pub fn new(cfg: Config, facts: Facts, listener: L) -> Result<Self, Error>;
    pub fn transport_up(&mut self, nonce: u32, now: u64) -> Result<(), Error>;
    pub fn transport_down(&mut self, now: u64) -> Result<(), Error>;
    pub fn set_mtu(&mut self, mtu: usize, now: u64) -> Result<(), Error>;
    pub fn receive(&mut self, data: &[u8], now: u64) -> Result<(), Error>;
    pub fn tick(&mut self, now: u64) -> Result<(), Error>;
    pub fn next_deadline(&self) -> Option<u64>;
    pub fn wire_unit_size(&self) -> usize;
    pub fn poll_send(&mut self, out: &mut [u8], now: u64) -> Result<Option<usize>, Error>;
    // publish, call, cancel, reply, ping, close, item, end, ritem, consume; state, peer, counter, counters
}
```

Time is a `u64` in milliseconds that the caller passes and that never goes back (an earlier value is taken as the latest). Every entry point
runs the due timers first, then its work, then reports through the listener before it returns, as in Go.

## Differences from Go

| Go | Rust | Why |
| --- | --- | --- |
| `NoDeadline` constant (`^uint64(0)`) | `next_deadline() -> Option<u64>` | `Option` says "no timer" in the type |
| `PollSend` returns `(0, nil)` for none | `Ok(None)` | the same reason |
| the listener is an interface the core calls; a callback may call `Publish`, `Reply`... on the same core | the core owns the listener (`Core<L>`); a handler gets a `Later` and queues `reply`, `publish`, `cancel`, `ping` on it, which the core runs as soon as the handler returns | a `&mut Core` cannot be lent to a callback of its own method; the order of effects is the same |
| `BAD_STATE` for an entry point called from a callback | the case cannot be written: the borrow checker refuses it; the variant stays for its number | |
| a panic in a callback is contained and raised again later | a panic in a callback unwinds through the core; the core is then not used again | no `catch_unwind` in `no_std`; the program layer owns the thread and the policy |
| `NonceSource` is a function given to `New` | `Listener::nonce(&mut self) -> u32` | one object holds what the application supplies; no boxed closure in `no_std` |
| payload slices valid until the callback returns | the same, as `&[u8]` with a lifetime of the call | the type states the rule |
| pointers between tables (`*txMsg`) | indexes into one arena of messages: the transmit slots, the control buffer and the messages that call entries build | no `Rc`, no `unsafe`, no self-reference |
| `Splitter.Feed(chunk, emit func)` with the core in the closure | the splitter is taken out of the core for the call and put back | the closure needs `&mut self` of the core |
| counters `[35]uint32`, `Counter` an integer | `Counters([u32; 35])`, `Counter` a `#[repr(u8)]` enum, `Counter::from_drop(DropReason)` | the compiler checks the table |
| errors are sentinel values compared with `errors.Is` | `Error` is a `Copy` enum; `match` | |

What stays the same: the three entry points and the application calls, the callbacks run inside the call that caused them, completions
come after every table is cleared and before SESSION_LOST (held while a session ends), no allocation grows on the receive path after `new`.

## The listener

```rust
pub trait Listener {
    fn on_message(&mut self, m: &Message<'_>, later: &mut Later) -> Result<(), Error>;
    fn on_request(&mut self, r: &Request<'_>, later: &mut Later) -> Result<(), Error>;
    fn on_item(&mut self, i: &Item<'_>, later: &mut Later) -> Result<(), Error>;
    fn on_result(&mut self, c: &Completion<'_>);
    fn on_event(&mut self, e: Event);
    fn on_later(&mut self, cmd: &Command, result: Result<(), Error>) {}
    fn nonce(&mut self) -> u32;
}
```

A handler returns `Ok`, `Busy`, `NoHandler`, `UnknownId`, `Unsupported` or `InvalidArgument` (answered MALFORMED); any other error is counted
as HANDLER_BAD_RESULT (spec 7.3). `Later` holds the commands the handler wants run; `on_later` gets the result of each, so a test can
check that a reply was accepted. `call` is not among them: it returns a call id, which a handler does not need.

## `no_std`

`wire` and `core` are `#![no_std]` with `alloc`: Link is for devices, Rust runs on ESP32 and Cortex-M, and the rule "no clock, no thread,
no I/O" is then checked by the compiler instead of by review. The cost is small: no `HashMap` (the tables are `Vec`s of a size fixed at
`new`), no `std::error::Error` (`core::error::Error`, stable since 1.81, is used), no `std::time`. `alloc` is used at `new` and for the
queues that have a bound set there; a core with no allocator at all (const-generic tables) is a later step, and the public API does not
depend on the choice. Only host targets are installed here: the `no_std` claim is checked by the attribute, not by a bare-metal build.

## The program layer is built on tokio

As `streams` is. One owner task per link calls the core and nothing else does; commands come in on an `mpsc`, answers go out on
`oneshot`s, the timer is a `sleep_until(next_deadline)` in the `select!`, the transport is a reader and a writer. Nothing in `core` knows
tokio, so a program on another executor, or on none, drives the core itself with the three entry points. See `docs/design-api.md`.
