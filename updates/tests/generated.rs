//! The generated code equals a fresh run. `UPDATE=1 cargo test -p tpp-updates --test generated` writes it again.

use std::path::{Path, PathBuf};

use prost::Message;

fn compare(copy: &str, want: &str) {
    let copy = Path::new(env!("CARGO_MANIFEST_DIR")).join(copy);
    if std::env::var_os("UPDATE").is_some() {
        std::fs::write(&copy, want).unwrap();
    }
    let have = std::fs::read_to_string(&copy).unwrap();
    assert!(
        have.replace("\r\n", "\n") == want.replace("\r\n", "\n"),
        "{} differs from a fresh run; UPDATE=1 writes it again",
        copy.display()
    );
}

/// The messages, from the descriptors of `testdata/updates.binpb` (a copy of `updates/updates.binpb` of the link repository).
#[test]
fn messages() {
    let set = std::fs::read(Path::new(env!("CARGO_MANIFEST_DIR")).join("testdata/updates.binpb"));
    let set = prost_types::FileDescriptorSet::decode(&set.unwrap()[..]).unwrap();
    let out = PathBuf::from(env!("CARGO_TARGET_TMPDIR"));
    prost_build::Config::new()
        .out_dir(&out)
        .disable_comments(["google", "buf"])
        .compile_fds(set)
        .unwrap();
    compare(
        "src/tpp/messages.rs",
        &std::fs::read_to_string(out.join("tpp.updates.v1.rs")).unwrap(),
    );
}

/// The two files of protoc-gen-link and the shared vectors, when the link repository is beside this one.
#[test]
fn copies_of_the_link_repository() {
    let here = Path::new(env!("CARGO_MANIFEST_DIR"));
    let repo = std::env::var_os("TPP_LINK_REPO")
        .map(PathBuf::from)
        .or_else(|| {
            here.ancestors()
                .flat_map(|d| [d.join("embedded/link"), d.join("link")])
                .find(|d| d.join("updates/updates.binpb").exists())
        });
    let Some(repo) = repo else {
        eprintln!("skipped: the link repository was not found (TPP_LINK_REPO)");
        return;
    };
    let golden = repo.join("plugin/tests/cases/rust_updates/golden");
    for (copy, original) in [
        ("src/tpp/link_table.rs", golden.join("link_table.rs")),
        (
            "src/tpp/updates/v1/updates_link.rs",
            golden.join("tpp/updates/v1/updates_link.rs"),
        ),
        (
            "testdata/manifest.vec",
            repo.join("updates/vectors/manifest.vec"),
        ),
        (
            "testdata/rollout.vec",
            repo.join("updates/vectors/rollout.vec"),
        ),
    ] {
        compare(copy, &std::fs::read_to_string(original).unwrap());
    }
    let set = |p: PathBuf| std::fs::read(p).unwrap();
    assert!(
        set(here.join("testdata/updates.binpb")) == set(repo.join("updates/updates.binpb")),
        "testdata/updates.binpb is not the one of the link repository"
    );
}
