#!/bin/sh
# The no_std claim of the crate, checked by builds (link#9). The core (`wire`, `core`, `codec`, `error`) is
# `no_std` with `alloc` when the feature `std` is off; what needs std or tokio sits behind its feature. Builds
#
#   1. --no-default-features                      the core alone
#   2. --no-default-features --features trace     the core with the trace sites (the hosted recorder needs std)
#   3. the default features                       std
#   4. --all-features
#
# and runs the trace tests (trace, trace_codes, trace_alloc) on the build of 2.
#
# then proves that the core alone has no dependency (cargo tree), and, for a real no_std proof, builds it for a
# bare-metal target when one is installed (rustup target list --installed: thumbv7em-none-eabihf or
# riscv32imc-unknown-none-elf). With none installed it says so and passes, unless LINK_REQUIRE_NO_STD_TARGET=1.
# Nothing is downloaded: `rustup target add` is for the caller to run.
#
# usage: tools/check_no_std.sh          (LINK_CARGO_FLAGS=--offline to keep cargo off the network)
set -eu

here=$(cd "$(dirname "$0")/.." && pwd)
cd "$here"
flags=${LINK_CARGO_FLAGS:-}

# build NAME ARGS...: one cargo build of the library, its last line shown under NAME.
build() {
	name=$1
	shift
	# shellcheck disable=SC2086
	if ! out=$(cargo build $flags -p tpp-link "$@" 2>&1); then
		printf '%s\n' "$out" >&2
		echo "FAILED: $name" >&2
		exit 1
	fi
	echo "$name: $(printf '%s\n' "$out" | tail -1)"
}

build "no default features" --no-default-features
build "no default features + trace" --no-default-features --features trace
build "no default features + test-hooks" --no-default-features --features test-hooks
build "default features"
build "all features" --all-features

# The trace tests need no more than the feature `trace`: the library under test is the `no_std` build.
# shellcheck disable=SC2086
if ! out=$(cargo test $flags -p tpp-link --no-default-features --features trace --test trace --test trace_codes --test trace_alloc 2>&1); then
	printf '%s\n' "$out" >&2
	echo "FAILED: the trace tests of the no_std build" >&2
	exit 1
fi
echo "trace tests, no default features: $(printf '%s\n' "$out" | grep '^test result' | sed 's/test result: //' | tr '\n' ' ')"

# The core alone pulls in no crate: `cargo tree` lists the package and nothing under it.
# shellcheck disable=SC2086
deps=$(cargo tree $flags -p tpp-link --no-default-features --features trace -e normal --prefix none | grep -vc '^tpp-link ' || true)
if [ "$deps" != 0 ]; then
	echo "FAILED: the core has $deps dependencies" >&2
	exit 1
fi
echo "dependencies of the core (with trace): 0"

# A target with no std: the compiler then proves that nothing of the core reaches for std.
found=
for target in thumbv7em-none-eabihf riscv32imc-unknown-none-elf; do
	if rustup target list --installed 2>/dev/null | grep -qx "$target"; then
		found=$target
		build "$target, no default features" --no-default-features --target "$target"
		build "$target, no default features + trace" --no-default-features --features trace --target "$target"
	fi
done
if [ -z "$found" ]; then
	echo "no such target installed (thumbv7em-none-eabihf, riscv32imc-unknown-none-elf): no bare-metal build run"
	if [ "${LINK_REQUIRE_NO_STD_TARGET:-0}" = 1 ]; then
		exit 1
	fi
fi
echo "OK: the core builds without std"
