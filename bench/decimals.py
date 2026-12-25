#!/usr/bin/env python3
"""Compares sums, products and extremes of decimals with exact arithmetic in Python, through Parquet files.

    python3 -I bench/decimals.py --shell target/bsql --seed 1 --work DIR

Most numbers are close to the limits of 64 bits or of their precision. Every case runs with 1 and 8 threads. It also
writes the largest and least number of all precisions from 1 to 76 and reads them back. Exit status 1: a difference.
"""
import argparse, decimal, json, os, random, subprocess, sys

D = decimal.Decimal
decimal.getcontext().prec = 100


def rows_of(shell, sql, threads, column):
    env = dict(os.environ, BLOOD_THREADS=str(threads))
    out = subprocess.run([shell, "--format", "json"], input=sql, capture_output=True, text=True, env=env)
    lines = [json.loads(x, parse_float=D, parse_int=D) for x in out.stdout.splitlines() if x.startswith("{")]
    found = [x for x in lines if column in x]
    if not found:
        raise SystemExit("no result: " + (out.stderr or out.stdout)[:300])
    return found


def random_case(o, rng, k):
    p = rng.choice([9, 15, 17, 18, 18, 18, 19, 24, 30])
    s = rng.randrange(0, min(p, 7))
    count, groups, top = rng.choice([40, 3000, 30000]), rng.choice([1, 4]), 10 ** p - 1
    near = rng.random() < 0.6
    rows = []
    for i in range(count):
        v = rng.randint(top - 1000, top) if near and rng.random() < 0.9 else rng.randint(-top, top)
        v = -v if rng.random() < 0.2 else v
        rows.append((D(v).scaleb(-s), D(rng.choice([rng.randint(-10 ** 4, 10 ** 4), rng.randint(0, 10)])).scaleb(-2), i % groups))
    path = os.path.join(o.work, "decimals%d.parquet" % k)
    sql = """COPY (SELECT CAST(x AS DECIMAL(%d,%d)) AS a, CAST(y AS DECIMAL(15,2)) AS b, g FROM (VALUES %s) v(x,y,g)) TO '%s';
SELECT g, sum(a) AS sa, sum(a*b) AS sab, sum(a*(1-b)) AS sd, min(a*b) AS mi, max(a) AS ma, count(*) AS c FROM '%s' GROUP BY g;
""" % (p, s, ",".join("('%s','%s',%d)" % r for r in rows), path, path)
    bad = 0
    for threads in (1, 8):
        for e in rows_of(o.shell, sql, threads, "sa"):
            z = [r for r in rows if r[2] == int(e["g"])]
            want = {"sa": sum(a for a, _, _ in z), "sab": sum(a * b for a, b, _ in z), "sd": sum(a * (1 - b) for a, b, _ in z),
                    "mi": min(a * b for a, b, _ in z), "ma": max(a for a, _, _ in z), "c": D(len(z))}
            for name, v in want.items():
                if D(str(e[name])) != v:
                    bad += 1
                    print("DECIMAL(%d,%d), %d rows, %d threads, %s: %s instead of %s" % (p, s, count, threads, name, e[name], v))
    os.remove(path)
    return bad


def precisions(o):
    sql = []
    for p in range(1, 77):
        path = os.path.join(o.work, "precision%d.parquet" % p)
        sql.append("COPY (SELECT CAST(x AS DECIMAL(%d,0)) x FROM (VALUES ('%s'),('-%s')) v(x)) TO '%s';" % (p, "9" * p, "9" * p, path))
        sql.append("SELECT %d AS p, max(x) AS hi, min(x) AS lo FROM '%s';" % (p, path))
    found = rows_of(o.shell, "\n".join(sql), 1, "hi")
    wrong = [int(x["p"]) for x in found if (D(str(x["hi"])), D(str(x["lo"]))) != (D(10) ** int(x["p"]) - 1, 1 - D(10) ** int(x["p"]))]
    for p in range(1, 77):
        os.remove(os.path.join(o.work, "precision%d.parquet" % p))
    if len(found) != 76 or wrong:
        print("precisions: %d of 76 read back, wrong: %s" % (len(found), wrong))
    return len(wrong) + 76 - len(found)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--shell", required=True)
    ap.add_argument("--work", required=True, help="a directory for the files")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--cases", type=int, default=60)
    o = ap.parse_args()
    o.shell = os.path.abspath(o.shell)
    os.makedirs(o.work, exist_ok=True)
    rng = random.Random(o.seed)
    bad = precisions(o) + sum(random_case(o, rng, k) for k in range(o.cases))
    print("%d cases and 76 precisions, %d differences" % (o.cases, bad))
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
