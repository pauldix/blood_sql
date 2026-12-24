#!/usr/bin/env python3
"""Runs the SQL in the tests of sqlparser-rs through our parser.

usage: scripts/sqlparser_rs_check.py [--list N] [--only WORD] DIR

DIR is the `tests` directory of a sqlparser-rs checkout. The script finds the calls of the helpers that parse a
text and compare the printed statement (`verified_stmt("..")`, `one_statement_parses_to("..", "..")` and so on), and
those of `parse_sql_statements` that an expected `ParserError` follows, when their arguments are string literals.
A call whose dialects the script cannot tell passes if any dialect gives the expected text.
"""

import argparse
import collections
import os
import re
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
HEAVY = os.path.join(ROOT, "scripts", "heavy.sh")
CALL = re.compile(
    r"(?:\b(\w+)\s*(?:\([^()]*\))?\s*\.\s*)?\b(verified_stmt|verified_only_select|verified_query|verified_expr"
    r"|one_statement_parses_to|statements_parse_to|expr_parses_to|verified_only_select_with_canonical"
    r"|verified_query_with_canonical|parse_sql_statements)\s*\(")
ERROR = re.compile(r"ParserError::(ParserError|TokenizerError)\(\s*|ParserError(\()\s*")
DIALECTS = {
    "pg": "postgresql", "ms": "mssql", "tsql": "mssql", "bigquery": "bigquery", "clickhouse": "clickhouse",
    "duckdb": "duckdb", "hive": "hive", "mysql": "mysql", "redshift": "redshift", "snowflake": "snowflake",
    "sqlite": "sqlite", "databricks": "databricks", "all_dialects": "generic",
}
ANY = ["generic", "postgresql", "mysql", "duckdb", "snowflake", "bigquery", "hive", "mssql", "clickhouse", "ansi",
       "redshift", "sqlite", "databricks"]
SKIP = {"no_std_recursion.rs", "pretty_print.rs", "sqlparser_custom_dialect.rs", "sqlparser_derive_dialect.rs",
        "sqlparser_oracle.rs", "sqlparser_teradata.rs", "sqlparser_spark.rs"}
ESCAPES = {"n": "\n", "t": "\t", "r": "\r", "\\": "\\", '"': '"', "'": "'", "0": "\0"}


def literal(s, at):
    """The string literal at `at` and the position after it, or None."""
    m = re.compile(r'r(#*)"').match(s, at)
    if m:
        end = s.index('"' + m.group(1), m.end())
        return s[m.end():end], end + 1 + len(m.group(1))
    if s[at:at + 1] != '"':
        return None
    at += 1
    out = []
    while s[at] != '"':
        if s[at] != "\\":
            out.append(s[at])
            at += 1
        elif s[at + 1] == "\n":
            at += 2
            while s[at].isspace():
                at += 1
        elif s[at + 1] in ESCAPES:
            out.append(ESCAPES[s[at + 1]])
            at += 2
        else:
            return None
    return "".join(out), at + 1


def argument(s, at, start):
    """The text of the argument at `at`: a literal or a variable bound to one after `start`."""
    at = re.compile(r"[\s&]*").match(s, at).end()
    joined = re.compile(r"concat!\(\s*").match(s, at)
    if joined:
        at, parts = joined.end(), []
        while s[at] != ")":
            one = literal(s, at)
            if one is None:
                return None
            parts.append(one[0])
            at = re.compile(r"[\s,]*").match(s, one[1]).end()
        return "".join(parts), at + 1
    found = literal(s, at)
    if found:
        return found
    name = re.compile(r"(\w+)\s*(?=[,)])").match(s, at)
    if not name:
        return None
    bound = None
    for m in re.finditer(r"\blet\s+(?:mut\s+)?%s(?::\s*&str)?\s*=\s*" % name.group(1), s[start:at]):
        bound = argument(s, start + m.end(), start)
    return bound and (bound[0], name.end())


def cases(path):
    """Yields (line, dialects, helper, sql, expected)."""
    with open(path, encoding="utf-8") as f:
        s = f.read()
    functions = [m.start() for m in re.finditer(r"^\s*fn ", s, re.M)]
    calls = list(CALL.finditer(s))
    for i, m in enumerate(calls):
        start = max((f for f in functions if f <= m.start()), default=0)
        first = argument(s, m.end(), start)
        if first is None:
            continue
        sql, at = first
        helper = m.group(2)
        expected = sql
        if helper == "parse_sql_statements":
            end = min([c.start() for c in calls[i + 1:i + 2]] + [f for f in functions if f > at][:1] + [len(s)])
            e = ERROR.search(s, at, end)
            message = e and argument(s, e.end(), start)
            if not message:
                continue
            expected = '%s("%s")' % (e.group(1) or "ParserError", message[0].replace("\\", "\\\\").replace('"', '\\"'))
        elif "parses_to" in helper or "canonical" in helper or helper == "statements_parse_to":
            second = argument(s, re.compile(r"\s*,\s*").match(s, at).end(), start)
            if second is None:
                continue
            expected = second[0] or sql
        who = m.group(1)
        if who is None or who == "self":
            dialects = ["generic"] if path.endswith(("common.rs", "regression.rs")) else ANY
        elif who.replace("_and_generic", "") in DIALECTS:
            dialects = [DIALECTS[who.replace("_and_generic", "")]]
        else:
            dialects = ANY
        yield s.count("\n", 0, m.start()) + 1, dialects, helper, sql, expected


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--list", type=int, default=20, help="how many failures to show per file")
    ap.add_argument("--only", default="", help="only files with this word in their name")
    ap.add_argument("dir")
    args = ap.parse_args()

    found = []
    for name in sorted(os.listdir(args.dir)):
        if name.endswith(".rs") and name not in SKIP and args.only in name:
            found += [(name, *c) for c in cases(os.path.join(args.dir, name))]
    out = os.path.join(ROOT, "target", "sqlparse")
    os.makedirs(out, exist_ok=True)
    tool = os.path.join(out, "sqlparse_tool")
    blood = os.path.expanduser("~/.blood/bin/blood")
    subprocess.run([HEAVY, blood, "build", "sqlparse_tool.main", "-o", tool], cwd=ROOT, check=True, stdout=subprocess.DEVNULL)
    data = os.path.join(out, "sqlparser_rs")
    with open(data, "w", encoding="utf-8") as f:
        inputs = ["\x1f".join((d, "50", "SELECT " + sql if "expr" in helper else sql))
                  for _, _, dialects, helper, sql, _ in found for d in dialects]
        f.write("\x1e".join(inputs))
    result = subprocess.run([tool, "show", data], check=True, stdout=subprocess.PIPE)
    texts = iter(result.stdout.decode("utf-8").split("\x1e")[:-1])

    counts = collections.defaultdict(collections.Counter)
    for name, line, dialects, helper, sql, expected in found:
        got = [next(texts) for _ in dialects]
        if "expr" in helper:
            expected = "SELECT " + expected
        if expected in got:
            counts[name]["pass"] += 1
            continue
        counts[name]["FAIL"] += 1
        if counts[name]["FAIL"] <= args.list:
            print(f"{name}:{line}: {dialects[0] if len(dialects) == 1 else 'any'}: {' '.join(sql.split())[:300]}")
            if expected != sql:
                print(f"    expected {expected[:300]}")
            print(f"    got      {got[0][:300]}")
    for name, c in counts.items():
        print(f"{c['pass']:6} pass {c['FAIL']:6} fail  {name}")
    return 1 if any(c["FAIL"] for c in counts.values()) else 0


if __name__ == "__main__":
    sys.exit(main())
