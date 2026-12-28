//! The MQTT 5 transport against a broker that runs in this process on 127.0.0.1: the session, calls, the three
//! shapes of stream, the largest unit, a lost connection, a broker that is replaced, two devices on one broker,
//! and ten thousand calls. No broker on the internet is used.
#![cfg(all(feature = "mqtt", feature = "program"))]

mod broker;
mod rig;
mod stub;

mod calls;
mod drops;
mod hosts;
mod limits;
mod refusals;
mod session;
mod soak;
mod streams;
