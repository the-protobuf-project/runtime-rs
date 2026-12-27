//! The required facts of a transport, refused by name.
#![cfg(feature = "tokio")]

use link::transport::{Bits, Facts, check};

#[test]
fn a_required_fact_that_the_transport_lacks_is_refused_by_name() {
    assert_eq!(Bits::NONE.to_string(), "none");
    let f = Facts {
        mtu: 100,
        boundaries: true,
        integrity: true,
        ordered: true,
        reliable: false,
    };
    assert_eq!(check(&f, Bits::ORDERED), Ok(()));
    assert_eq!(check(&f, Bits::BOUNDARIES | Bits::INTEGRITY), Ok(()));
    let e = check(&f, Bits::ORDERED | Bits::RELIABLE).unwrap_err();
    assert_eq!(e.to_string(), "link: transport lacks reliable");
    assert_eq!(
        (Bits::ORDERED | Bits::RELIABLE).to_string(),
        "ordered|reliable"
    );
}
