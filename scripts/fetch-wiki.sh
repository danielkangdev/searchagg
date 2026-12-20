#!/bin/sh
# Downloads the latest Simple English Wikipedia articles dump from the
# official Wikimedia dumps, checks its SHA-1, and converts it to JSON lines.
# Usage: sh scripts/fetch-wiki.sh          (run from the repository root)
# Writes data/ (not committed): the dump, data/articles.jsonl,
# data/queries.tsv (titles, redirect titles and link texts, for the load
# test), data/redirects.tsv (for cmd/evalsearch) and data/SOURCE.txt.
# The text is CC BY-SA 4.0 (and GFDL); see data/SOURCE.txt for attribution.
set -e
cd "$(dirname "$0")/.."
BASE=https://dumps.wikimedia.org/simplewiki/latest
mkdir -p data
curl -fsSL "$BASE/simplewiki-latest-sha1sums.txt" -o data/sha1sums.txt
# The checksum file names the dated dump, e.g. simplewiki-20261201-pages-articles.xml.bz2
NAME=$(grep -o 'simplewiki-[0-9]*-pages-articles\.xml\.bz2$' data/sha1sums.txt | head -1)
[ -n "$NAME" ] || { echo "no pages-articles dump listed" >&2; exit 1; }
DATE=$(echo "$NAME" | sed 's/simplewiki-\([0-9]*\)-.*/\1/')
URL=https://dumps.wikimedia.org/simplewiki/$DATE/$NAME
if [ ! -f "data/$NAME" ]; then
	curl -fL "$URL" -o "data/$NAME.part"
	mv -f "data/$NAME.part" "data/$NAME"
fi
WANT=$(grep " $NAME\$" data/sha1sums.txt | cut -d' ' -f1)
GOT=$(sha1sum "data/$NAME" | cut -d' ' -f1)
[ "$WANT" = "$GOT" ] || { echo "SHA-1 mismatch for $NAME" >&2; exit 1; }
cat > data/SOURCE.txt <<SRC
Source: $URL
Dump date: $DATE
SHA-1: $GOT
Licence: Creative Commons Attribution-ShareAlike 4.0 (CC BY-SA 4.0) and GFDL.
Text by the contributors of Simple English Wikipedia; see each article's
history at https://simple.wikipedia.org/wiki/<Title>.
Downloaded: $(date -u +%Y-%m-%dT%H:%M:%SZ)
SRC
go run ./cmd/wikiload -in "data/$NAME" -out data/articles.jsonl -queries data/queries.tsv -redirects data/redirects.tsv
