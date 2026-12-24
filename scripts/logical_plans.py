#!/usr/bin/env python3
"""Compare only the logical plans of the EXPLAIN records of DataFusion's test files.

    slt --show --quiet explain.slt joins | scripts/logical_plans.py [-v] [--config]

reads what the runner of docs/slt.md prints with --show and says for each file how many logical plans are the
same as DataFusion's. A record can fail for its physical plan and still count here. -v prints the plans that
differ, --config counts each combination of a configMatrix on its own instead of each query once.
"""

import collections
import re
import sys

LINE = re.compile(r"^\d\d\)")


def logical(rows):
    """The lines of the logical plan in the rows of an EXPLAIN, without the line numbers; None without one."""
    out = None
    for row in rows:
        # The runner writes the first cell, the plan type, before the first line of its plan.
        if row.startswith(("physical_plan", "initial_", "analyzed_", "logical_plan after ")):
            if out:
                break
            out = None
        elif row.startswith("logical_plan"):
            out = []
            row = row[len("logical_plan"):].strip()
        if out is not None and row and LINE.match(row):
            out.append(LINE.sub("", row).rstrip())
        elif out is not None and row:
            out.append(row)
    return out


def records(lines):
    """(place, sql, expected rows, got rows, whole text of what we got) for each record."""
    place, part, parts = None, None, {}
    for line in lines:
        line = line.rstrip("\n")
        if line.startswith("=== "):
            if place:
                yield place, parts
            place, part, parts = line.split(" ")[1], None, collections.defaultdict(list)
        elif line in ("[sql]", "[expected]", "[got]", "[difference]"):
            part = line
        elif part:
            parts[part].append(line)
    if place:
        yield place, parts


def same_plan(want, got):
    """Whether the plans are the same; <slt:ignore> in the test stands for any text."""
    if got is None:
        return False
    pattern = ".*".join(re.escape(part) for part in "\n".join(want).split("<slt:ignore>"))
    return re.fullmatch(pattern, "\n".join(got), re.DOTALL) is not None


def main():
    verbose = "-v" in sys.argv
    each = "--config" in sys.argv
    same, total, seen = collections.Counter(), collections.Counter(), set()
    why = collections.Counter()
    for place, parts in records(sys.stdin):
        want = logical(parts["[expected]"])
        if want is None or (not each and place in seen):
            continue
        seen.add(place)
        file = re.sub(r".*test_files/", "", place).rsplit(":", 1)[0]
        got = logical(parts["[got]"])
        total[file] += 1
        if same_plan(want, got):
            same[file] += 1
            continue
        text = "\n".join(parts["[got]"])
        if got is None:
            why[text.replace("[error]", "").strip().split("\n")[0][:110]] += 1
        else:
            why["(another plan)"] += 1
        if verbose:
            shown = "\n".join(got) if got is not None else text
            print(f"=== {place}\n" + "\n".join(parts["[sql]"]) + "\n--- want\n" + "\n".join(want) + "\n--- got\n" + shown + "\n")
    for file in sorted(total):
        print(f"{same[file]:5} of {total[file]:5}  {file}")
    print(f"{sum(same.values()):5} of {sum(total.values()):5}  all logical plans")
    for text, n in why.most_common(25):
        print(f"{n:5}  {text}")


main()
