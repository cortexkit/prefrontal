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

if ! python3 tools/print_pages.py --book "$BOOK" --quiet; then
    cat >&2 <<'HELP'
pack-recipes: the pages could not be printed.

Read the error above;
if a recipe names an ingredient that the pantry list lacks, add it there:

    python3 tools/pantry.py add <ingredient>
HELP
    exit 2
fi

tar -czf "$OUT" -C "$BOOK" recipes pages
echo "pack-recipes: wrote $OUT with $count recipes"
