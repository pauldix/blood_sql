#!/usr/bin/env bash
# Runs the hand-made files in pkg/slt/testdata, where a comment above each record says how it must
# end, and checks every row of the results: right answers pass, wrong ones are caught, and records
# lost to a crash or timeout count as failed. A few seconds after the build.
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
cd "$repo"
out=target/slt/selftest
mkdir -p "$out"
scripts/heavy.sh blood build slt.main -o target/slt/slt >/dev/null
failed=0
fail() { echo "FAILED: $*"; failed=1; }

# The outcomes the files ask for, as FILE LINE [TAB] STATUS REASON [TAB] SETTING.
wanted() { # DIR
    (cd "$1" && for f in *.slt *.part; do
        [ -f "$f" ] || continue
        awk -v f="$f" '
            /^# want: / { want = substr($0, 9); next }
            /^# want-file: / { print f "\tfile\t" substr($0, 14); next }
            /^(statement|query|system) / { print f ":" FNR "\t" (want == "" ? "pass" : want); want = "" }
        ' "$f"
    done)
}

run() { # NAME ARGS...
    local name=$1; shift
    target/slt/slt --engine scripted --tests "pkg/slt/testdata/$name" --out "$out/$name.tsv" --quiet "$@" > "$out/$name.log" 2>&1 && return 0 || return $?
}

status=0; run scripted || status=$?
[ $status = 1 ] || fail "scripted: exit status $status, not 1"
status=0; run runs --timeout 3 || status=$?
[ $status = 1 ] || fail "runs: exit status $status, not 1"

for name in scripted runs; do
    wanted pkg/slt/testdata/$name > "$out/$name.want"
    awk -F'\t' -v name="$name" '
        NR == FNR {
            if ($2 == "file") { file_want[$1] = $3 } else { want[$1] = $2 }
            next
        }
        FNR == 1 { next }
        $5 == "file" {
            if (!($1 in file_want) || index($9, file_want[$1]) == 0) { print "unexpected file failure: " $1 ": " $9; bad = 1 }
            seen_file[$1] = 1
            next
        }
        {
            where = $1
            if ($4 != "") { split($4, part, " < "); where = part[1]; sub(/^.*\//, "", where) }
            where = where ":" $3
            seen[where] = 1
            rows++
            if (!(where in want)) { print "no such record: " where; bad = 1; next }
            w = want[where]
            got = $6 ($6 == "fail" && w ~ /^fail (crash|timeout|not run)/ ? " " $8 : "")
            if (match(w, / in /)) {
                w = index(", " $2 ",", ", " substr(w, RSTART + 4) ",") ? "fail" : "pass"
            }
            if (got != w) { print where " [" $2 "]: want " w ", got " got " (" $8 ": " $9 ")"; bad = 1 }
        }
        END {
            for (w in want) if (!(w in seen)) {
                f = w; sub(/:[0-9]*$/, "", f)
                # A file that cannot be read has no records.
                if (!(f in file_want)) { print "missing: " w; bad = 1 }
            }
            for (f in file_want) if (!(f in seen_file)) { print "file did not fail: " f; bad = 1 }
            if (!bad) print "ok: " name " (" rows " records)"
            exit bad
        }
    ' "$out/$name.want" "$out/$name.tsv" || failed=1
done

# The totals must be the rows of the results file, with loose passes counted apart.
for name in scripted runs; do
    awk -F'\t' 'NR > 1 { k = ($8 == "loose") ? "loose" : $6; n[k]++; if (k != "loose") t++ } END { print n["pass"] + 0, n["fail"] + 0, n["skipped"] + 0, t + 0, n["loose"] + 0 }' "$out/$name.tsv" > "$out/$name.sum"
    awk '$1 == "all" { print $2, $3, $4, $5, $7 }' "$out/$name.log" | cmp -s - "$out/$name.sum" || fail "$name: the summary does not add up"
done

# A comparison with the same results is quiet; with a record turned from fail to pass and one
# from pass to fail it names both.
run scripted --compare "$out/scripted.tsv" || fail "compare: a repeated run differs"
grep -q '^newly failing: 0$' "$out/scripted.log" && grep -q '^newly passing: 0$' "$out/scripted.log" || fail "compare: a repeated run differs"
awk -F'\t' -v OFS='\t' '$1 == "statements.slt" && $6 == "pass" && !a++ { $6 = "fail" } $1 == "values.slt" && $6 == "fail" && !b++ { $6 = "pass" } 1' "$out/scripted.tsv" > "$out/edited.tsv"
status=0; run scripted --compare "$out/edited.tsv" || status=$?
[ $status = 1 ] || fail "compare: exit status $status with a newly failing record"
grep -q '^newly failing: 1$' "$out/scripted.log" && grep -q '^newly passing: 1$' "$out/scripted.log" || fail "compare: changes missed"

# A line filter runs one query; the others are skipped, not passed.
status=0; run scripted plans.slt:2 || status=$?
[ $status = 0 ] || fail "line filter: exit status $status"
[ "$(awk -F'\t' 'NR > 1 { n[$6]++ } END { print n["pass"] + 0 }' "$out/scripted.tsv")" = 1 ] || fail "line filter: not exactly one record passed"

[ $failed = 0 ] && echo "ok: all"
exit $failed
