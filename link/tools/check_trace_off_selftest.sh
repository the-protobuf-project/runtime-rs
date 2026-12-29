#!/bin/sh
# Shows that tools/check_trace_off.sh is strict: in a scratch clone (never in this tree) a one-line change
# of the core with the feature `trace` off is committed, and the check must say DIFFERENT and exit 1 for
# each one; with no change it must say OK (the control). Two changes: a constant of the core, which
# reaches the example's assembly, and the polynomial of the CRC in the wire code, a change of data of the
# same size, which only the assembly of the library can show.
#
# usage: tools/check_trace_off_selftest.sh      (offline; one build of two trees for each of three runs)
set -eu

here=$(cd "$(dirname "$0")/.." && pwd)
top=$(git -C "$here" rev-parse --show-toplevel)
work=${TMPDIR:-/tmp}/check_trace_off_selftest
rm -rf "$work"
git clone -q "$top" "$work/clone"
orig=$(git -C "$work/clone" rev-parse HEAD)
export GIT_AUTHOR_NAME=selftest GIT_COMMITTER_NAME=selftest GIT_AUTHOR_EMAIL= GIT_COMMITTER_EMAIL=
bad=0

# run LABEL EXPECTED-EXIT: runs the check of the working tree on the clone's HEAD against the base.
run() {
	cp "$here/tools/check_trace_off.sh" "$work/clone/link/tools/"
	cp "$here/examples/trace_size.rs" "$work/clone/link/examples/"
	rc=0
	TMPDIR="$work" sh "$work/clone/link/tools/check_trace_off.sh" 253feb7 HEAD >"$work/out" 2>&1 || rc=$?
	if [ "$rc" = "$2" ]; then echo "ok: $1: exit $rc, $(grep -E '^(OK|DIFFERENT)' "$work/out")"
	else echo "WRONG: $1: exit $rc, expected $2" >&2; tail -5 "$work/out" >&2; bad=1; fi
}

# change FILE OLD NEW: one line of the clone, committed, so that the check sees it as HEAD.
change() {
	git -C "$work/clone" reset -q --hard "$orig"
	grep -qF "$2" "$work/clone/link/$1" || { echo "the line '$2' is not in $1: update this test" >&2; exit 2; }
	sed "s/$2/$3/" "$work/clone/link/$1" >"$work/changed"
	cp "$work/changed" "$work/clone/link/$1"
	git -C "$work/clone" commit -q -a -m "one line of $1"
}

git -C "$work/clone" reset -q --hard "$orig"
run "no change" 0
change src/core/hello.rs "const RATE_MS: u64 = 100;" "const RATE_MS: u64 = 101;"
run "core/hello.rs, RATE_MS 100 to 101" 1
change src/wire/crc.rs "0xEDB8_8320" "0xEDB8_8321"
run "wire/crc.rs, POLY 0xEDB8_8320 to 0xEDB8_8321" 1
exit $bad
