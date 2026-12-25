#!/usr/bin/env python3
"""Builds the public page from site/page.html and the published results.

    python3 -I site/build.py --out DIR [--results bench/results/published]

Each NAME.tsv of the results is one suite, with one line per query and number of threads; meta.json describes the run.
The page shows every line of the files. Nothing is left out, and a query without a time shows why.
"""
import argparse, csv, html, json, math, os, re

HERE = os.path.dirname(os.path.abspath(__file__))
ORDER = ["tpch", "clickbench", "h2o_groupby", "h2o_join", "h2o_window", "micro"]
TITLES = {
    "tpch": ("TPC-H", "22 queries, scale factor 1"),
    "clickbench": ("ClickBench", "43 queries on one of the 100 parts of the hits table, 1 million rows"),
    "h2o_groupby": ("db-benchmark, group by", "10 million rows"),
    "h2o_join": ("db-benchmark, join", "10 million rows"),
    "h2o_window": ("db-benchmark, window functions", "10 million rows, queries 1 to 12 of the variant in DataFusion's repository"),
    "micro": ("Single operations", "one operation for each query on 10 million rows"),
}
# A file whose queries are of two kinds becomes two suites, so that neither hides the other in a mean:
# the first query of the second one, its title, and what it is.
SPLIT = {"h2o_window": (13, "db-benchmark, top rows of each partition", "10 million rows, queries 13 to 29 of the same variant: windows of which only the first rows are kept")}


def number(s):
    try:
        v = float(s)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) and v > 0 else None


def load(path):
    with open(path, newline="") as f:
        rows = list(csv.DictReader(f, delimiter="\t"))
    engines = [k[3:] for k in rows[0] if k.startswith("ms ")]
    out = []
    for r in rows:
        q = {"q": r["query"].split("/", 1)[-1], "t": int(r["threads"]), "n": int(number(r.get("rounds")) or 0), "e": {}}
        for e in engines:
            c = {"ms": number(r.get("ms " + e)), "cpu": number(r.get("cpu_ms " + e)), "mb": number(r.get("mb " + e))}
            if e != "blood":
                c["r"] = number(r.get("ratio " + e))
                check = (r.get("check " + e) or "").strip()
                if check not in ("", "ok", "-"):
                    c["check"] = check
            q["e"][e] = c
        for key, name in (("rewritten for", "rewritten"), ("errors", "errors"), ("single run", "single")):
            v = (r.get(key) or "").strip()
            if v not in ("", "-"):
                q[name] = v
        out.append(q)
    return engines, out


def natural(s):
    return [int(x) if x.isdigit() else x for x in re.split(r"(\d+)", s)]


def describe(meta, names):
    """The texts of the page that come from meta.json."""
    runs = [meta["suites"][n] for n in names]
    commits = sorted({r["commit"] for r in runs})
    versions = sorted({json.dumps(r["versions"]) for r in runs})
    options = sorted({o for r in runs for o in r["settings"]["datafusion+"]["always"]})
    if len(commits) != 1 or len(versions) != 1:
        raise SystemExit("the suites were measured with different versions: %s %s" % (commits, versions))
    v = json.loads(versions[0])
    dates = sorted({r["date"] for r in runs})
    return {
        "hardware": meta["hardware"],
        "commit": commits[0],
        "versions": "DataFusion %s, DuckDB %s, ClickHouse %s" % (v["datafusion"], v["duckdb"], v["clickhouse"]),
        "date": dates[0] if len(dates) == 1 else dates[0] + " to " + dates[-1],
        "options": ", ".join(o.split(" = ")[0].replace("datafusion.", "", 1) for o in options),
    }


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", required=True)
    ap.add_argument("--results", default=os.path.join(HERE, "..", "bench", "results", "published"))
    a = ap.parse_args()
    with open(os.path.join(a.results, "meta.json")) as f:
        run = meta = json.load(f)
    suites, engines, missing, files = [], [], [], []
    for name in ORDER:
        path = os.path.join(a.results, name + ".tsv")
        if not os.path.exists(path):
            missing.append(TITLES[name][0])
            continue
        found, rows = load(path)
        files.append(name)
        engines += [e for e in found if e not in engines]
        rows.sort(key=lambda r: (natural(r["q"]), r["t"]))
        title, about = TITLES[name]
        if name in SPLIT:
            start, second, what = SPLIT[name]
            later = [r for r in rows if natural(r["q"].lstrip("q"))[1] >= start]
            rows = [r for r in rows if r not in later]
            suites.append({"id": name, "title": title, "about": about, "rows": rows})
            suites.append({"id": name + "_top", "title": second, "about": what, "rows": later})
        else:
            suites.append({"id": name, "title": title, "about": about, "rows": rows})
    process = [
        {"suite": s["title"], "t": x["threads"], "e": x["engine"], "clock": 1 / float(x["process"]["time ratio by clock"]),
         "process": 1 / float(x["process"]["time ratio by process"])}
        for s in suites if s["id"] in files for x in run["suites"][s["id"]].get("geometric means and counts", []) if x.get("process")]
    first = [
        {"suite": s["title"], "t": x["threads"], "e": x["engine"], "best": 1 / float(x["first"]["time ratio of the best runs"]),
         "first": 1 / float(x["first"]["time ratio by clock"]), "own": float(x["first"]["first by best run, blood"]),
         "theirs": float(x["first"]["first by best run, engine"])}
        for s in suites if s["id"] in files for x in run["suites"][s["id"]].get("geometric means and counts", []) if x.get("first")]
    data = json.dumps({"engines": engines, "suites": suites, "process": process, "first": first}, separators=(",", ":")).replace("</", "<\\/")
    with open(os.path.join(HERE, "page.html")) as f:
        page = f.read()
    with open(os.path.join(HERE, "facts.json")) as f:
        meta = dict(json.load(f), **describe(meta, files))
    if not any(x.get("first") for v in json.load(open(os.path.join(a.results, "meta.json")))["suites"].values() for x in v["geometric means and counts"]):
        missing.append("the first run of each query, and whole processes")
    meta["pending"] = "Still being measured: %s." % "; ".join(missing) if missing else ""
    if "first run" in meta["pending"]:
        meta["pending"] += (" All times here are the best of several runs. In an earlier version, the lead was smaller in the first run of a query, "
                            "above all on ClickBench with 8 threads and in the joins, and with one thread DataFusion was ahead in the first run of the joins. "
                            "The first run of window functions with 8 threads got about a quarter slower since then, because of a setting that makes repeated joins faster.")
    for key in re.findall(r"\{\{(\w+)\}\}", page):
        if key != "DATA":
            page = page.replace("{{%s}}" % key, html.escape(str(meta[key])))
    page = page.replace("{{DATA}}", data)
    os.makedirs(a.out, exist_ok=True)
    with open(os.path.join(a.out, "index.html"), "w") as f:
        f.write(page)
    open(os.path.join(a.out, ".nojekyll"), "w").close()
    print("%s: %d suites, %d lines" % (a.out, len(suites), sum(len(s["rows"]) for s in suites)))


if __name__ == "__main__":
    main()
