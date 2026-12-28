#!/bin/sh
# tracing-tests.md T1: with the feature `trace` off the core compiles to the same code as before the
# sites were added. Builds examples/trace_size.rs in release mode at BASE (default: the commit before
# the tracing work) and at HEAD, one after the other in the same directory so that paths agree, and
# compares the assembly with the names of the symbols replaced (a function that moved to another
# file keeps its code and changes its name) and the size of the binary.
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

# emit REV NAME: builds REV and keeps its normalised assembly and binary size under NAME.
emit() {
	rm -rf "$src"
	mkdir -p "$src"
	git -C "$top" archive "$2" | tar -x -C "$src"
	mkdir -p "$src/link/examples"
	cp "$here/examples/trace_size.rs" "$src/link/examples/trace_size.rs"
	find "$CARGO_TARGET_DIR" -name 'trace_size*.s' -delete 2>/dev/null || true
	(cd "$src" && cargo rustc --offline --release -p tpp-link --example trace_size -- --emit asm -C codegen-units=1 2>&1 | tail -1)
	asm=$(find "$CARGO_TARGET_DIR/release" -name 'trace_size*.s' | head -1)
	sed -e 's/_ZN[A-Za-z0-9_.$]*E/SYM/g' -e '/^[[:space:]]*\.\(file\|loc\|cfi_\|ident\|p2align\)/d' \
		-e '/^[[:space:]]*\.asciz[[:space:]]*"\\0[0-9][0-9]\\000/d' -e 's/\.L[A-Za-z0-9_.$]*/.L/g' "$asm" >"$work/$1.s"
	wc -c <"$CARGO_TARGET_DIR/release/examples/trace_size" | tr -d ' ' >"$work/$1.size"
	echo "$1 ($2): $(wc -l <"$work/$1.s" | tr -d ' ') lines of assembly, binary $(cat "$work/$1.size") bytes"
}

emit base "$base"
emit head "$head"
if cmp -s "$work/base.size" "$work/head.size" && cmp -s "$work/base.s" "$work/head.s"; then
	echo "OK: with the feature off the release build is the same code and size as at $base"
else
	echo "DIFFERENT from $base:" >&2
	diff "$work/base.s" "$work/head.s" | head -40 >&2
	exit 1
fi
