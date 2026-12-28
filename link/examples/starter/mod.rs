//! The starter of Link in Rust: the Thermometer service of examples/starter of the link
//! repository, with a host and a device.
//!
//! The root of a program that uses it declares two modules: this one, as `mod starter`, and
//! the payload messages, as `mod acme` (the generated service code names them as
//! `crate::acme::thermo::v1::Name`). The example `starter_host` and the test `starter` each
//! do, by a `#[path]`.
//!
//! - [`host`] runs eight phases, or the case `bounds` of the starter README, against any device
//!   that serves the starter, the C device and the C++ device of runtime-cpp included.
//! - [`device`] is a device written against the generated code of the role device.
//! - [`cli`] is the command line of `starter_host [-case bounds] LOCAL_PORT REMOTE_PORT [REMOTE_HOST]`.
//! - [`generated`] is the service code of protoc-gen-link, as copies that a test compares with
//!   the golden files of the plugin.

pub mod cli;
pub mod device;
pub mod dur;
pub mod generated;
pub mod host;
#[cfg(feature = "mqtt")]
pub mod mqtt_device;
#[cfg(feature = "mqtt")]
pub mod mqtt_host;
