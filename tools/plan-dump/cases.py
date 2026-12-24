#!/usr/bin/env python3
"""Shortens the plans that `dump.rs` wrote to what `opt_tool` reads: cases.py FILE

Every case is kept once. Cases with nodes that only DataFusion's tests have are dropped.
"""
import sys

seen = set()
for case in open(sys.argv[1]).read().split("#### ")[1:]:
    head, body = case.split("\n", 1)
    name, _, rules, passes, result = head.split(" ") if head.count(" ") == 4 else (head, "", "", "", "")
    if result != "plan" or "UNSUPPORTED" in body:
        continue
    source, rest = body.split("\n---- plain\n")
    want = rest.split("\n---- schema\n")[1].strip("\n")
    if "filter_null_join_keys" not in rules:
        source = source.replace("%set filter_null_join_keys\n", "")
    if (rules, passes, source) in seen:
        continue
    seen.add((rules, passes, source))
    print(f"#### {name} {rules} {passes}\n{source}\n----\n{want}")
