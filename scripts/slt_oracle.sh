#!/usr/bin/env bash
# Checks the Blood runner against the sqllogictest crate DataFusion uses: parsed records, verdicts
# with the scripted engine, formatted floats and error patterns. Needs cargo (Rust 1.85 or later)
# and the checkout; see docs/slt.md. Takes under a minute once the oracle is built.
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
reference=${SLT_REFERENCE:-$HOME/blood_sql_ref/datafusion}
out=$repo/target/slt/oracle
mkdir -p "$out"
(cd "$repo/tools/slt-oracle" && "$repo/scripts/heavy.sh" cargo build --release -q -j "${CARGO_JOBS:-3}")
(cd "$repo" && scripts/heavy.sh blood build slt.main -o target/slt/slt >/dev/null)
rust=$repo/tools/slt-oracle/target/release/slt-oracle
slt=$repo/target/slt/slt
failed=0

check() { # NAME
    if cmp -s "$out/$1.rust" "$out/$1.blood"; then
        echo "ok: $1 ($(wc -l < "$out/$1.rust") lines)"
    else
        echo "DIFFERENT: $1, see: diff $out/$1.rust $out/$1.blood"
        failed=1
    fi
}

cd "$reference/datafusion/sqllogictest"
find test_files ../../datafusion-testing/data -name '*.slt' | sort > "$out/files"
# The crate keeps the `./` of `include ./x`; only the spelling of the path differs.
xargs "$rust" parse < "$out/files" | sed 's#/\./#/#g' > "$out/records.rust" &
xargs "$slt" --dump-records < "$out/files" > "$out/records.blood" &
wait
check records

"$rust" floats 7 300000 > "$out/floats.rust"
"$slt" --dump-floats 7 300000 > "$out/floats.blood"
check floats

# Every error pattern of test_files and some of the sqlite corpus, each matched against the text of
# every other one.
patterns() { grep -a -o $'\terror pattern [^\t]*' | sed 's/^\terror pattern //; s/\\\\/\\/g' | sort -u; }
{
    grep -a $'^[a-z]*\ttest_files/' "$out/records.rust" | patterns
    grep -a -v $'^[a-z]*\ttest_files/' "$out/records.rust" | patterns | awk 'NR % 60 == 1'
} > "$out/patterns"
"$rust" regex "$out/patterns" > "$out/regex.rust"
"$slt" --dump-regex "$out/patterns" > "$out/regex.blood"
check regex

cd "$repo/pkg/slt/testdata/scripted"
find . -name '*.slt' | sort > "$out/scripted"
xargs "$rust" run < "$out/scripted" | sed 's#/\./#/#g' > "$out/verdicts.rust"
xargs "$slt" --dump-verdicts < "$out/scripted" > "$out/verdicts.blood"
check verdicts

# These take more than 2 GB.
[ $failed = 1 ] || rm -f "$out"/records.*
exit $failed
