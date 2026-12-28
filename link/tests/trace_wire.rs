//! Tracing changes no byte on the wire (tracing-tests.md T1, the wire half). The script of
//! `common/wirescript.rs` gives one digest, a constant of the test; it is the same with the feature
//! `trace` off (this file runs in a default build too) and on, with any mask.

mod common;

use common::wirescript::run;

/// The digest and the number of units of the script, taken from a build with the feature off.
const WIRE: (u64, usize) = (9_723_834_704_095_505_641, 25);

#[test]
fn the_script_puts_the_same_bytes_on_the_wire_in_every_build() {
    assert_eq!(run(|_| {}), WIRE);
}

#[cfg(feature = "trace")]
#[test]
fn every_mask_puts_the_same_bytes_on_the_wire() {
    for mask in [0u8, 1, 3, 15] {
        let d = run(|p| {
            p.a.listener().mask = mask;
            p.b.listener().mask = mask;
        });
        assert_eq!(d, WIRE, "mask {mask}");
    }
}
