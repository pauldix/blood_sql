#!/bin/bash
# Builds the page from bench/results/published and pushes it to the branch gh-pages, which GitHub Pages serves:
#   site/publish.sh
set -eu
top=$(cd "$(dirname "$0")/.." && pwd)
url=$(git -C "$top" remote get-url origin)
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT
if git -C "$top" ls-remote --exit-code --heads origin gh-pages > /dev/null 2>&1; then
    git clone -q --depth 1 --branch gh-pages "$url" "$dir/pages"
else
    git init -q -b gh-pages "$dir/pages"
    git -C "$dir/pages" remote add origin "$url"
fi
for key in user.name user.email; do
    git -C "$dir/pages" config "$key" "$(git -C "$top" config "$key")"
done
python3 -I "$top/site/build.py" --out "$dir/pages"
cd "$dir/pages"
git add -A
if git diff --cached --quiet; then
    echo "nothing changed"
    exit 0
fi
git commit -q -m "The page, built from $(git -C "$top" rev-parse --short HEAD)"
git push -q origin HEAD:gh-pages
echo "pushed $(git rev-parse --short HEAD) to gh-pages"
