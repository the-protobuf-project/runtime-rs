//! The generated copies are the golden files of the plugin.

use std::fs;

/// The files that protoc-gen-link writes for the target rust and the api service, one run for
/// each role, relative to the folder of a role.
const FILES: [&str; 2] = ["acme/thermo/v1/thermometer_link.rs", "link_table.rs"];

#[test]
fn the_generated_copies_are_the_golden_files_of_the_plugin() {
    let Some(repo) = crate::repo::need("the_generated_copies_are_the_golden_files_of_the_plugin")
    else {
        return;
    };
    let examples = format!("{}/examples/starter/generated", env!("CARGO_MANIFEST_DIR"));
    let mut compared = 0;
    for role in ["host", "device"] {
        for f in FILES {
            let golden = repo.join(format!("plugin/tests/cases/rust_starter_{role}/golden/{f}"));
            let copy = format!("{examples}/{role}/{f}");
            let want = fs::read(&golden).unwrap_or_else(|e| panic!("{}: {e}", golden.display()));
            let got = fs::read(&copy).unwrap_or_else(|e| panic!("{copy}: {e}"));
            assert!(
                got == want,
                "{copy} differs from {}; to take the golden file: cp {} {copy}",
                golden.display(),
                golden.display()
            );
            compared += 1;
        }
    }
    eprintln!("golden: {compared} files equal, byte for byte, to the golden files of the plugin");
}
