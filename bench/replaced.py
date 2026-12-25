#!/usr/bin/env python3
"""Files that change between two queries of one session must not be read by what the session remembers of them.

    python3 bench/replaced.py --shell PATH [--scratch DIR]

Tables of all formats lie over a file, a link to a file, a directory, a link to a directory, a link inside of a directory and
a directory with partitions. A session queries them all, then other processes replace the files, and it queries them again,
three times: after a wait, so that a change shows in the time stamps, at once, and with the old time of modification. The
answers must be those of a new session. The session reads each round of queries from a named pipe. Last, the file of a table
is replaced all the time while a session queries it.
"""
import argparse
import os
import shutil
import subprocess
import sys
import threading
import time

FORMATS = ["parquet", "csv", "json", "arrow"]
PLACES = ["file", "link", "directory", "linked directory", "link in directory", "partition"]
WAYS = ["in place", "rename"]
ROUNDS = 4
QUERIES = ["SELECT count(*) FROM {t}", "SELECT count(*), min(i), max(i) FROM {t}", "SELECT count(*), sum(i) FROM {t} WHERE i > 2500",
           "SELECT i, s FROM {t} ORDER BY i DESC LIMIT 2"]


def run(shell, sql):
    p = subprocess.run([shell, "--format", "csv", sql], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    if p.returncode:
        sys.exit(f"{sql[:200]}\n{p.stdout[-500:]}")
    return p.stdout


def open_pipe(path, session, output):
    """Waits until the session reads from this pipe, so that it is done with the one before."""
    while session.poll() is None:
        try:
            fd = os.open(path, os.O_WRONLY | os.O_NONBLOCK)
            os.set_blocking(fd, True)
            return os.fdopen(fd, "w")
        except OSError:
            time.sleep(0.01)
    with open(output) as f:
        sys.exit("FAIL the session ended early: " + f.read()[-300:])


def replace(file, version, way, keep_time):
    old = os.stat(file)
    if way == "in place":
        with open(version, "rb") as r, open(file, "r+b") as w:
            w.write(r.read())
            w.truncate()
    else:
        shutil.copy(version, file + ".new")
        os.replace(file + ".new", file)
    if keep_time:
        os.utime(file, ns=(old.st_atime_ns, old.st_mtime_ns))


def flipped(shell, top, rounds, others, pause):
    """Queries while another process replaces a file all the time, every `pause` seconds: each answer has to be that of one
    version. With `others`, the table has so many more files, and each query makes it anew. Then the planner lists all files
    long before it opens the one that changes, which is the last."""
    folder = f"{top}/flip{others}"
    os.makedirs(folder)
    versions = [f"{top}/flip{others}.{v}" for v in range(2)]
    want = []
    # The longer one has many row groups, most of them beyond the length of the other.
    for v, (rows, add) in zip(versions, [(2000, 0), (300000, 10000)]):
        run(shell, "SET datafusion.execution.parquet.max_row_group_size = 20000; "
                   f"COPY (SELECT value + {add} AS i FROM generate_series(1, {rows})) TO '{v}' STORED AS PARQUET")
    for i in range(others):
        shutil.copy(versions[0], f"{folder}/{i:04}.parquet")
    file, sql = folder + "/last.parquet", "SELECT (SELECT count(*) FROM t) AS n, count(i) AS c, min(i) AS a, max(i) AS b, sum(i) AS s FROM t"
    create = f"CREATE OR REPLACE EXTERNAL TABLE t STORED AS PARQUET LOCATION '{folder}/'; "
    for v in versions:
        shutil.copy(v, file)
        want.append(run(shell, create + sql).split()[-1])
    with open(top + "/flip.sql", "w") as f:
        f.write((create + sql + ";\n") * rounds if others else create + (sql + ";\n") * rounds)
    session = subprocess.Popen([shell, "--format", "csv", "--file", top + "/flip.sql"], stdout=subprocess.PIPE,
                               stderr=subprocess.STDOUT, text=True)
    reader = threading.Thread(target=lambda: got.append(session.stdout.read()))
    got, k = [], 0
    reader.start()
    while session.poll() is None:
        os.link(versions[k % 2], file + ".new")
        os.replace(file + ".new", file)
        k += 1
        time.sleep(pause)
    reader.join()
    lines = [x for x in got[0].split("\n") if x and not x.startswith("n,c,")]
    seen = [lines.count(w) for w in want]
    print(f"{'ok  ' if sum(seen) == rounds else 'FAIL'} {rounds} queries over {others + 1} files while one is replaced {k} times: "
          f"{seen[0]} and {seen[1]} answers are those of the two versions"
          + "".join("\n     " + x[:200] for x in lines if x not in want)[:1000], flush=True)
    return sum(seen) == rounds


def answers(text):
    return text.split("x\nquery ")[1:]


def main():
    a = argparse.ArgumentParser()
    a.add_argument("--shell", default=os.environ.get("BLOOD_SQL_CLI", "target/bsql"))
    a.add_argument("--scratch", default="target/replaced")
    a.add_argument("--show", type=int, default=8, help="how many wrong answers to print for each round")
    a.add_argument("--others", type=int, default=300, help="how many more files the last table has: at most 127 stay open while they are read")
    o = a.parse_args()
    shell, top = os.path.abspath(o.shell), os.path.abspath(o.scratch)
    shutil.rmtree(top, ignore_errors=True)
    os.makedirs(top)
    # Versions of the contents. The second and the third have the same length, as only digits differ.
    versions = {}
    for f in FORMATS:
        for v, (rows, add) in enumerate([(2000, 0), (3000, 2000), (3000, 5000), (3000, 6000)]):
            versions[f, v] = os.path.join(top, f"version{v}.{f}")
            run(shell, f"COPY (SELECT value + {add} AS i, concat('s', value + {add}) AS s FROM generate_series(1, {rows})) "
                       f"TO '{versions[f, v]}' STORED AS {f.upper()}")
    tables, files = [], []
    for f in FORMATS:
        for place in PLACES:
            for way in WAYS:
                t = f"{f}_{place}_{way}".replace(" ", "_")
                at = os.path.join(top, t)
                os.makedirs(at + "/data/p=1")
                os.makedirs(at + "/table")
                file = f"{at}/data/{'p=1/' if place == 'partition' else ''}x.{f}"
                shutil.copy(versions[f, 0], file)
                location, more = file, ""
                if place == "link":
                    location = f"{at}/link.{f}"
                    os.symlink(file, location)
                elif place == "directory":
                    location = at + "/data/"
                elif place == "linked directory":
                    location = at + "/linked/"
                    os.symlink("data", at + "/linked")
                elif place == "link in directory":
                    location = at + "/table/"
                    os.symlink(file, f"{at}/table/y.{f}")
                    shutil.copy(versions[f, 0], f"{at}/table/z.{f}")
                elif place == "partition":
                    location, more = at + "/data/", "PARTITIONED BY (p) "
                files.append((f, file, way))
                tables.append((t, f"CREATE EXTERNAL TABLE {t} STORED AS {f.upper()} {more}LOCATION '{location}'"))
    create = ";\n".join(x for _, x in tables) + ";\n"
    names = [f"{t}: {q.format(t=t)}" for t, _ in tables for q in QUERIES]
    text = "".join(f"SELECT 'query {i}' AS x;\n{q.split(': ', 1)[1]};\n" for i, q in enumerate(names))
    with open(top + "/create.sql", "w") as f:
        f.write(create)
    pipes = [f"{top}/round{k}.sql" for k in range(ROUNDS)]
    for p in pipes:
        os.mkfifo(p)
    time.sleep(1.5)
    bad = 0
    with open(top + "/out.txt", "w") as out, open(top + "/out.txt") as seen:
        session = subprocess.Popen([shell, "--format", "csv", "--file", top + "/create.sql"] + [x for p in pipes for x in ("--file", p)],
                                   stdout=out, stderr=subprocess.STDOUT)
        pipe = open_pipe(pipes[0], session, top + "/out.txt")
        for k in range(ROUNDS):
            with pipe:
                pipe.write(text)
            if k + 1 < ROUNDS:
                pipe = open_pipe(pipes[k + 1], session, top + "/out.txt")
            else:
                session.wait()
            got, want = answers(seen.read()), answers(run(shell, create + text))
            if len(want) != len(names) or len(got) != len(names):
                sys.exit(f"FAIL round {k}: {len(got)} answers, a new session has {len(want)} of {len(names)}")
            # The link and the file next to it, so that not both sessions leave it out.
            linked = [w.split()[-1] for n, w in zip(names, want) if "link_in_directory" in n and "count(*) FROM" in n]
            if set(linked) != {"4000" if k == 0 else "5000"}:
                sys.exit(f"FAIL round {k}: tables with a link in the directory have {linked} rows")
            wrong = [f"{n}: {g.split()[1:]} instead of {w.split()[1:]}" for n, g, w in zip(names, got, want) if g != w]
            bad += len(wrong)
            print(f"{'FAIL' if wrong else 'ok  '} round {k}: {len(wrong)} of {len(names)} answers are not those of a new session"
                  + "".join("\n     " + x for x in wrong[:o.show]), flush=True)
            if k + 1 < ROUNDS:
                for f, file, way in files:
                    replace(file, versions[f, k + 1], way, k == 2)
                if k == 0:
                    time.sleep(1.5)
    bad += not flipped(shell, top, 2000, 0, 0.001)
    bad += not flipped(shell, top, 300, o.others, 0.02)
    if not bad:
        shutil.rmtree(top)
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
