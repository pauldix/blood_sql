#!/usr/bin/env bash
# Builds the runner and runs DataFusion's sqllogictest files. See docs/slt.md.
#
#   scripts/slt.sh [FILTER...] [--save NAME] [--compare NAME] [OPTION...]
#
# FILTER is part of a file's path, or FILE:LINE for one query. --save keeps the results as NAME;
# --compare lists records that newly fail or pass since the run saved as NAME, and then the exit
# status says whether something newly fails. --release builds with optimizations, which takes minutes
# instead of seconds; use it to measure time. Other options: slt --help.
set -euo pipefail
caller=$PWD
cd "$(dirname "$0")/.."
export PATH="$HOME/.blood/bin:$PATH"
mkdir -p target/slt

save=
mode=--dev
args=()
while [ $# -gt 0 ]; do
    case $1 in
        --release) mode=--release; shift ;;
        --save|--compare)
            [[ ${2:-} =~ ^[A-Za-z0-9._-]+$ ]] || { echo "slt.sh: $1 needs a name" >&2; exit 2; }
            if [ "$1" = --save ]; then
                save=$2
            elif [ -f "target/slt/$2.tsv" ]; then
                args+=(--compare "target/slt/$2.tsv")
            else
                echo "slt.sh: no saved run '$2'; saved:" $(cd target/slt && ls -- *.tsv 2>/dev/null | sed 's/\.tsv$//') >&2
                exit 2
            fi
            shift 2 ;;
        --tests|--reference|--work|--out)
            # Paths are the caller's.
            [ $# -ge 2 ] || { echo "slt.sh: $1 needs a value" >&2; exit 2; }
            args+=("$1" "$(realpath -m "$caller/$2" 2>/dev/null)"); [[ $2 = /* ]] && args[-1]=$2
            shift 2 ;;
        *) args+=("$1"); shift ;;
    esac
done

# Do not wrap this script in heavy.sh: the build goes through it, and the runner itself starts no process
# while memory is low.
# The runner is copied so that a build by a later call cannot replace it under a running one.
scripts/heavy.sh blood build slt.main $mode -o target/slt/slt >/dev/null
exe=target/slt/slt.$$
cp target/slt/slt "$exe"
trap 'rm -f "$exe"' EXIT
[ -n "$save" ] && args+=(--out "target/slt/$save.tsv")
nice -n 10 "$exe" "${args[@]}"
