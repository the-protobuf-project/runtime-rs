//! tracing-tests.md T10: the link crate gets no dependency on the telemetry crate, with the feature
//! `trace` or without it; the adapter is the only crate that has both.

use std::process::Command;

fn tree(package: &str, features: &str) -> String {
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
    let out = Command::new(cargo)
        .args([
            "tree",
            "--offline",
            "-p",
            package,
            "--features",
            features,
            "--edges",
            "normal,build",
        ])
        .output()
        .expect("cargo runs");
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).expect("utf-8")
}

#[test]
fn the_link_crate_does_not_depend_on_telemetry() {
    let all = tree(
        "tpp-link",
        "trace,program,memory,udp,serial,provider,protobuf",
    );
    assert!(all.starts_with("tpp-link "), "{all}");
    assert!(!all.contains("telemetry"), "{all}");
    let adapter = tree("tpp-link-telemetry", "");
    assert!(
        adapter.contains("tpp-telemetry ") && adapter.contains("tpp-link "),
        "{adapter}"
    );
}
