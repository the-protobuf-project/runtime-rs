# runtime-rs developer tasks.

docgen := "cargo run --quiet --manifest-path tools/docgen/Cargo.toml --"

# Show the available recipes.
default:
    @just --list

# Regenerate the README crate table from cargo metadata.
docs:
    {{ docgen }}

# Fail if a crate is undocumented or the README table is stale (CI).
docs-check:
    {{ docgen }} --check

# The Tauri store alone, as a desktop app builds it (default features off): lint and test
# it, and fail if Arrow, OpenTelemetry or tiny-keccak reaches its dependency tree (CI).
database-tauri-store-alone:
    #!/usr/bin/env bash
    set -euo pipefail
    lean=(-p tpp-database --no-default-features)
    targets=(--lib --test tauri_store --test repository_tauri)
    cargo clippy "${lean[@]}" --features tauri-store-test "${targets[@]}" -- -D warnings
    cargo test "${lean[@]}" --features tauri-store-test "${targets[@]}"
    tree=$(cargo tree "${lean[@]}" --features tauri-store --target all -e normal,build --prefix none)
    if grep -E '^(arrow-[a-z]+|opentelemetry[a-z_-]*|tracing-opentelemetry|tiny-keccak|tpp-telemetry) ' <<< "$tree"; then
        echo "a Tauri-store-only build of tpp-database compiles the crates above" >&2
        exit 1
    fi
    echo "tpp-database with tauri-store alone: no Arrow, no OpenTelemetry"
