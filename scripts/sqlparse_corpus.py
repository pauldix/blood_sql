#!/usr/bin/env python3
"""Parses every statement of sqllogictest files and compares the outcome with what the files expect.

    scripts/sqlparse_corpus.py [--sample N] [--bench REPEAT] [--list N] PATH...

PATH is a file or a directory (searched for .slt, .slt.part and .test files). A record that is not marked
`error` must parse. A record whose expected error comes from the parser must be refused with that error. Prints
the counts and the first N of each kind of difference; exits with 1 if there are any.
--sample N takes every Nth file.
"""

import argparse
import collections
import os
import re
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
HEAVY = os.path.join(ROOT, "scripts", "heavy.sh")
DEFAULT_LIMIT = "51"
PARSER_ERROR = re.compile(r"SQL error|sql parser|ParserError|TokenizerError|Expected: ")
SETTING = re.compile(r"\s*(?:set\s+datafusion\.sql_parser\.(\w+)\s*(?:=|to)\s*'?(\w+)'?|reset\s+datafusion\.sql_parser\.(\w+))\s*;?\s*$", re.I)

def find_files(paths):
    for path in paths:
        if os.path.isfile(path):
            yield path
        for folder, _, names in sorted(os.walk(path)):
            for name in sorted(names):
                if name.endswith((".slt", ".slt.part", ".test")):
                    yield os.path.join(folder, name)


def records(path):
    """Yields (line number, header, sql, expected error lines or None)."""
    with open(path, encoding="utf-8", errors="replace") as f:
        lines = f.read().split("\n")
    i = 0
    other_engine = False
    while i < len(lines):
        head = lines[i].split()
        start = i
        i += 1
        if head[:1] == ["onlyif"] and head[1:2] != ["datafusion"] or head[:2] == ["skipif", "datafusion"]:
            other_engine = True
            continue
        if not head or head[0] not in ("statement", "query"):
            continue
        skipped, other_engine = other_engine, False
        sql = []
        while i < len(lines) and lines[i].strip() and lines[i] != "----":
            sql.append(lines[i])
            i += 1
        error = None
        if len(head) > 1 and head[1] == "error":
            inline = lines[start].split("error", 1)[1].strip()
            error = ("regex", inline)
            if i < len(lines) and lines[i] == "----":
                body = []
                i += 1
                # An expected message ends with two empty lines or the end of the file.
                while i < len(lines) and (lines[i].strip() or (i + 1 < len(lines) and lines[i + 1].strip() and not is_header(lines[i + 1]))):
                    body.append(lines[i])
                    i += 1
                error = ("text", "\n".join(body).strip())
        else:
            while i < len(lines) and lines[i].strip():
                i += 1
        if not skipped:
            yield start + 1, "\n".join(sql), error


def build_tool():
    """Builds the parsing tool unless it is newer than its sources; returns its path and folder."""
    out = os.path.join(ROOT, "target", "sqlparse")
    os.makedirs(out, exist_ok=True)
    tool = os.path.join(out, "sqlparse_tool")
    sources = [os.path.join(ROOT, "pkg", p, n) for p in ("sqlparse", "sqlparse_tool") for n in os.listdir(os.path.join(ROOT, "pkg", p)) if not n.endswith("_tests.blood")]
    if not os.path.exists(tool) or os.path.getmtime(tool) < max(map(os.path.getmtime, sources)):
        blood = os.path.expanduser("~/.blood/bin/blood")
        subprocess.run([HEAVY, blood, "build", "sqlparse_tool.main", "-o", tool], cwd=ROOT, check=True, stdout=subprocess.DEVNULL)
    return tool, out


def is_header(line):
    word = line.split(None, 1)[0]
    return line.startswith("#") or word in ("statement", "query", "include", "halt", "skipif", "onlyif")


def as_datafusion(outcome, limit):
    """The text DataFusion shows for an error of the tool."""
    if outcome == "RecursionLimitExceeded":
        return f"DataFusion error: SQL error: RecursionLimitExceeded (current limit: {limit})"
    if outcome.startswith(("ParserError(", "TokenizerError(")):
        return "DataFusion error: SQL error: " + outcome
    return "DataFusion error: " + outcome


def expects(error, text):
    kind, expected = error
    if kind == "regex":
        return re.search(expected, text) is not None
    return expected == text


def main():
    ap = argparse.ArgumentParser(usage=__doc__)
    ap.add_argument("--sample", type=int, default=1)
    ap.add_argument("--bench", type=int, default=0)
    ap.add_argument("--list", type=int, default=20)
    ap.add_argument("paths", nargs="+")
    args = ap.parse_args()

    cases = []
    for path in list(find_files(args.paths))[:: args.sample]:
        dialect, limit = "generic", DEFAULT_LIMIT
        for line, sql, error in records(path):
            cases.append((path, line, sql, error, dialect, limit))
            m = SETTING.match(sql)
            if m and error is None:
                name = (m.group(1) or m.group(3)).lower()
                if name == "dialect":
                    dialect = m.group(2) or "generic"
                elif name == "recursion_limit":
                    limit = m.group(2) or DEFAULT_LIMIT

    tool, out = build_tool()
    data = os.path.join(out, "corpus")
    with open(data, "w", encoding="utf-8") as f:
        f.write("\x1e".join("\x1f".join((c[4], c[5], c[2])) for c in cases))
    if args.bench:
        subprocess.run([HEAVY, tool, "bench", data, str(args.bench)], check=True)
        return 0
    result = subprocess.run([tool, "check", data], check=True, stdout=subprocess.PIPE)
    outcomes = result.stdout.decode("utf-8").split("\n")[:-1]
    if len(outcomes) != len(cases):
        sys.exit(f"{len(cases)} statements, but {len(outcomes)} outcomes")

    counts = collections.Counter()
    found = collections.defaultdict(list)
    for (path, line, sql, error, _, limit), outcome in zip(cases, outcomes):
        parsed = outcome.startswith("ok ")
        if error is None:
            kind = "parses" if parsed else "REFUSED, must parse"
        elif PARSER_ERROR.search(error[1]):
            if parsed:
                kind = "PARSES, must be refused"
            else:
                kind = "refused as expected" if expects(error, as_datafusion(outcome, limit)) else "REFUSED WITH ANOTHER ERROR"
        elif parsed:
            kind = "parses, refused later"
        else:
            # The expected error may be written loosely, or be raised by DataFusion's own part of the parser.
            kind = "refused as expected" if expects(error, as_datafusion(outcome, limit)) else "REFUSED, must fail later"
        counts[kind] += 1
        if kind[1].isupper():
            found[kind].append((path, line, sql, error, outcome))
    for kind, some in found.items():
        print(f"== {kind}")
        for path, line, sql, error, outcome in some[: args.list]:
            print(f"{path}:{line}: {outcome}")
            if error:
                print(f"    expected {error[1]}")
            print("    " + " ".join(sql.split())[:300])
    for kind, n in sorted(counts.items()):
        print(f"{n:8} {kind}")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
