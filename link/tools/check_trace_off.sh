#!/bin/sh
# tracing-tests.md T1: with the feature `trace` off the core compiles to the same code as before the
# sites were added.
#
# What it proves: with the feature off, BASE (default: 253feb7, the commit before the tracing work) and
# HEAD give the same instructions for (1) the core as it is compiled into examples/trace_size.rs (the
# core is generic over its listener, so its functions are built there) and (2) the library itself
# (`link`, default features, every function that is not generic), and the same size of the
# example's binary. Both are built in release mode with one code generation unit, one after the other
# in the same directory so that paths agree.
#
# What it does not compare, on purpose: the names of symbols and the hash in them (the hash changes
# whenever a Cargo.toml changes, features and dependencies included, with the same instructions: it
# changed at c4d6ccb, the MQTT feature, with no change of code), the hash of the anonymous constants,
# debug lines and panic locations. A change of a function, a constant or the size of any of them still
# fails. Names of functions are not compared, so a function that only moved or was renamed passes.
# Both mangling schemes are normalised (v0, the default of current compilers, and the legacy one).
#
# Each build starts from an empty target directory, so a source tree extracted with old file times can
# never be taken for built. tools/check_trace_off_selftest.sh shows that a one-line change makes it fail.
#
# usage: tools/check_trace_off.sh [BASE-REV [HEAD-REV]]      (offline; the example is taken from the working tree)
set -eu

base=${1:-253feb7}
head=${2:-HEAD}
here=$(cd "$(dirname "$0")/.." && pwd)
top=$(git -C "$here" rev-parse --show-toplevel)
work=${TMPDIR:-/tmp}/check_trace_off
src="$work/src"
rm -rf "$work"
mkdir -p "$work"
export CARGO_TARGET_DIR="$work/target" CARGO_INCREMENTAL=0 CARGO_PROFILE_RELEASE_DEBUG=0

# normalise FILE: the assembly with the parts that change without a change of code left out.
normalise() {
	sed -E -e 's/_ZN[A-Za-z0-9_.$]*E/SYM/g' \
		-e 's/(^|[^A-Za-z0-9_])__?R[A-Z][A-Za-z0-9_]*/\1SYM/g' \
		-e '/^[[:space:]]*\.(file|loc|ident)/d' \
		-e '/^[[:space:]]*\.asciz[[:space:]]*"\\0[0-9][0-9]\\000/d' \
		-e 's/l_anon\.[0-9a-f]+/l_anon/g' -e 's/\.L[A-Za-z0-9_.$]*/.L/g' "$1"
}

# asm KIND NAME: the assembly of the last cargo build, normalised, under NAME.KIND.s
keep() {
	file=$(find "$CARGO_TARGET_DIR/release" -name "$1*.s" | head -1)
	[ -n "$file" ] || { echo "no assembly of $1 was written" >&2; exit 2; }
	normalise "$file" >"$work/$2.$1.s"
	grep -q SYM "$work/$2.$1.s" || { echo "the assembly of $1 has no symbol: the check would compare nothing" >&2; exit 2; }
	rm -f "$file"
}

# emit NAME REV: builds REV and keeps its normalised assembly and the binary size under NAME.
emit() {
	rm -rf "$src" "$CARGO_TARGET_DIR"
	mkdir -p "$src"
	git -C "$top" archive "$2" | tar -x -C "$src"
	mkdir -p "$src/link/examples"
	cp "$here/examples/trace_size.rs" "$src/link/examples/trace_size.rs"
	cd "$src"
	cargo rustc --offline --release -p tpp-link --lib -- --emit asm,link -C codegen-units=1 2>&1 | tail -1
	keep link "$1"
	cargo rustc --offline --release -p tpp-link --example trace_size -- --emit asm -C codegen-units=1 2>&1 | tail -1
	keep trace_size "$1"
	wc -c <"$CARGO_TARGET_DIR/release/examples/trace_size" | tr -d ' ' >"$work/$1.size"
	cd "$work"
	echo "$1 ($2): $(wc -l <"$work/$1.link.s" | tr -d ' ') lines of assembly of the library, $(wc -l <"$work/$1.trace_size.s" | tr -d ' ') of the example, binary $(cat "$work/$1.size") bytes"
}

emit base "$base"
emit head "$head"
same=yes
cmp -s "$work/base.size" "$work/head.size" || same=no
cmp -s "$work/base.link.s" "$work/head.link.s" || same=no
cmp -s "$work/base.trace_size.s" "$work/head.trace_size.s" || same=no
if [ "$same" = yes ]; then
	echo "OK: with the feature off the release build is the same code and size as at $base"
else
	echo "DIFFERENT from $base:" >&2
	diff "$work/base.link.s" "$work/head.link.s" | head -40 >&2 || true
	diff "$work/base.trace_size.s" "$work/head.trace_size.s" | head -40 >&2 || true
	cat "$work/base.size" "$work/head.size" >&2
	exit 1
fi
