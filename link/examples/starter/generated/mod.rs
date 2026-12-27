//! The service code that protoc-gen-link writes for the target rust, one run for each role
//! (docs/generator.md 12.16), kept as copies. The test `golden` compares each file, byte for
//! byte, with the golden file of the plugin, and says which `cp` makes them equal.
//!
//! Regenerate with `protoc-gen-link` and the parameters of the plugin's case rust_starter_host
//! and rust_starter_device (`target=rust,config=link.yaml,api=service,role=host` or `device`).

/// The files of `role=device`: the service object with publish and serve.
pub mod device;
/// The files of `role=host`: the service object with subscribe and call.
pub mod host;
