#!/bin/bash
# Runs the unit tests of all packages, or of those named, and prints one line for each:
#   scripts/unit_tests.sh [PACKAGE...]
# UNIT_JOBS packages run at once (default 4), each through scripts/heavy.sh. The output of a package is left in
# target/units/PACKAGE.txt. Ends with status 1 if a test fails or does not compile.
# It names the test files of a package, because `blood test pkg/NAME` also runs those of every package that uses it.
set -u
cd "$(dirname "$0")/.." || exit 2
out=target/units
mkdir -p "$out"
export out
one() {
    local files start status
    files=$(grep -rlE '^test ' "pkg/$1" --include='*.blood')
    [ -n "$files" ] || { echo "$1: no tests"; return 1; }
    start=$(date +%s)
    # shellcheck disable=SC2086 # one word for each file
    BLOOD_TEST_TIMEOUT_MS=${BLOOD_TEST_TIMEOUT_MS:-120000} scripts/heavy.sh timeout 1500 blood test $files > "$out/$1.txt" 2>&1
    status=$?
    echo "$1: status $status, $(($(date +%s) - start)) s, $(grep -o 'picked=.*' "$out/$1.txt" | tail -1)"
    grep -E '^(refused|FAIL|failed) ' "$out/$1.txt" | cut -c1-250
    [ $status = 0 ]
}
export -f one
packages=${*:-$(grep -rlE '^test ' pkg --include='*.blood' | cut -d/ -f2 | sort -u)}
# shellcheck disable=SC2086
printf '%s\n' $packages | xargs -P "${UNIT_JOBS:-4}" -I{} bash -c 'one {}' || exit 1
