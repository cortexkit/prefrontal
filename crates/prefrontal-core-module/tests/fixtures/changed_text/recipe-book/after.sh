#!/usr/bin/env bash
# Pack the recipe book: check the recipes, print the pages, and write one archive.
set -euo pipefail

BOOK=${1:?usage: pack-recipes.sh <book folder>}
OUT=${2:-"$BOOK/recipes.tar.gz"}

[[ -d $BOOK/recipes ]] || { echo "pack-recipes: $BOOK/recipes is missing" >&2; exit 2; }
count=$(find "$BOOK/recipes" -name '*.md' | wc -l)

if [ "$count" -eq 0 ]; then
    echo "
pack-recipes: no recipes found.
    Looking with \`ls recipes\` alone won't show a recipe in a subfolder.
    # Put each recipe in its own Markdown file, then run this script again.
" >&2
    exit 2
fi

# EXPLAIN A FAILED PRINT by what the page printer wrote, read from its own error log.
# Only the printer's "unknown ingredient" message means that the pantry list is short.
# Any other failure (a full disk, or a printer that's switched off) gets a different
# answer: adding to the pantry list wouldn't help, and would leave an ingredient there
# that no recipe uses.
explain_failed_print() {
    local log=$1 first
    if grep -q 'unknown ingredient' "$log"; then
        cat >&2 <<'HELP'
pack-recipes: the pages could not be printed.

Read the error above;
a recipe names an ingredient that the pantry list lacks, so add it there:

    python3 tools/pantry.py add <ingredient>
HELP
        return
    fi
    first=$(grep -m1 -E '^error(\[[0-9]+\])?:' "$log" || true)
    {
        echo "pack-recipes: the pages could not be printed, and the pantry list is not the cause."
        if [ -n "$first" ]; then echo "  first error: $first"; fi
    } >&2
}
# END EXPLAIN A FAILED PRINT

# The printer's errors go to the terminal as they happen and to PRINT_LOG, so the failure
# can be explained from what was actually written.
PRINT_LOG=$(mktemp)
if ! python3 tools/print_pages.py --book "$BOOK" --quiet 2> >(tee "$PRINT_LOG" >&2); then
    explain_failed_print "$PRINT_LOG"
    rm -f "$PRINT_LOG"
    exit 2
fi
rm -f "$PRINT_LOG"

tar -czf "$OUT" -C "$BOOK" recipes pages
echo "pack-recipes: wrote $OUT with $count recipes"
