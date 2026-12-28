#!/bin/sh
# Copies the shared test vectors of the link repository into testdata/vectors
# and rewrites the checksum list SHA256SUMS next to them.
#
# usage: tools/sync-vectors.sh PATH-TO-LINK-CHECKOUT
#
# Only the *.linkvec files of PATH/vectors and the files of PATH/vectors/noise are copied (the
# generators and the third-party files stay behind). The vector test fails on a file that is
# missing from the list, missing on disk, or whose sha256 differs from the list.
set -eu

if [ "$#" -ne 1 ] || [ ! -d "$1/vectors" ]; then
	echo "usage: $0 PATH-TO-LINK-CHECKOUT (the folder that holds vectors/)" >&2
	exit 2
fi

here=$(cd "$(dirname "$0")/.." && pwd)
dest="$here/testdata/vectors"
mkdir -p "$dest"
rm -f "$dest"/*.linkvec "$dest"/SHA256SUMS
cp "$1"/vectors/*.linkvec "$dest"/
# The Noise entry (data of the cacophony project, never edited) goes with its own checksum list.
noise="$here/testdata/noise"
mkdir -p "$noise"
cp "$1"/vectors/noise/cacophony-*.json "$1"/vectors/noise/SHA256SUMS "$1"/vectors/noise/README.md "$noise"/

# mqtt.linkvec waits in vectors/pending of the link repository: no runner counts it among the 16 files. It goes to
# testdata/pending, which the vector test of the 16 files does not read, with a checksum list of its own.
pending="$here/testdata/pending"
if [ -f "$1/vectors/pending/mqtt.linkvec" ]; then
	mkdir -p "$pending"
	cp "$1/vectors/pending/mqtt.linkvec" "$pending/"
	(cd "$pending" && { shasum -a 256 mqtt.linkvec 2>/dev/null || sha256sum mqtt.linkvec; } >SHA256SUMS)
fi

cd "$dest"
if command -v shasum >/dev/null 2>&1; then
	shasum -a 256 *.linkvec >SHA256SUMS
else
	sha256sum *.linkvec >SHA256SUMS
fi
echo "copied $(ls -1 *.linkvec | wc -l | tr -d ' ') files into $dest"
