#!/bin/bash
# Writes pkg/opt_tool/cases.txt: the plans that DataFusion's optimizer unit tests give to the rules, and the results.
#   tools/plan-dump/run.sh DATAFUSION_SOURCES WORK_DIRECTORY
# The work directory gets a patched copy of the sources and Cargo's output, about 2 GB.
set -eu
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
work=$2/datafusion
[ -e "$work" ] && { echo "$work is already there" >&2; exit 1; }
mkdir -p "$work"
rsync -a --exclude .git --exclude target --exclude testing --exclude parquet-testing --exclude docs "$1/" "$work/"
python3 "$here/patch.py" "$work"
cd "$work"
export CARGO_TARGET_DIR=$2/target CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0
"$root/scripts/heavy.sh" cargo test -p datafusion-optimizer --lib -j4 --no-run
rm -f "$2/plans.txt"
PLAN_DUMP=$2/plans.txt "$root/scripts/heavy.sh" cargo test -p datafusion-optimizer --lib -- --test-threads=1 | tail -3
python3 "$here/cases.py" "$2/plans.txt" >"$root/pkg/opt_tool/cases.txt"
