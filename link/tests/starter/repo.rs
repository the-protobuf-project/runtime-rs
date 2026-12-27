//! Finding the link repository, which holds the plugin, its golden cases and the proto of the
//! starter.

use std::path::{Path, PathBuf};

/// The link repository: the folder that `TPP_LINK_REPO` names, else `embedded/link` or `link` in
/// a parent folder of this crate; the one that holds the golden cases of the plugin. `None`
/// when there is none.
pub fn find() -> Option<PathBuf> {
    if let Some(d) = std::env::var_os("TPP_LINK_REPO") {
        return Some(PathBuf::from(d));
    }
    let mut dir = Some(Path::new(env!("CARGO_MANIFEST_DIR")));
    while let Some(d) = dir {
        for rel in ["embedded/link", "link"] {
            let c = d.join(rel);
            if c.join("plugin/tests/cases/rust_starter_host").is_dir() {
                return Some(c);
            }
        }
        dir = d.parent();
    }
    None
}

/// The repository, or the message that a test prints when it compared nothing; with
/// `TPP_LINK_REQUIRE=1` the missing repository fails the test.
pub fn need(test: &str) -> Option<PathBuf> {
    let found = find().filter(|d| d.join("examples/starter/thermo.binpb").is_file());
    if found.is_none() {
        let why = "the link repository was not found (set TPP_LINK_REPO)";
        assert!(
            std::env::var("TPP_LINK_REQUIRE").as_deref() != Ok("1"),
            "{test}: {why}"
        );
        eprintln!(
            "{test} SKIPPED: {why}: nothing was compared; TPP_LINK_REQUIRE=1 makes this a failure"
        );
    }
    found
}
