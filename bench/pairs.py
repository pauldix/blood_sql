"""Saved measurements, and the rule that turns them into one ratio.

A pair is one process of each engine, right after each other, for one query and number of threads. Its time is the best
of the runs in the process, its CPU time the mean of all but the first. Which engine goes first changes from pair to pair.
- The ratio of a query is the median of the ratios of its pairs, ours divided by the reference's.
- Every query gets 3 pairs. If a ratio then looks doubtful, it gets 7, and all of them count. Those of h2o_window get 3 in
  any case, because one pair can take minutes.
- Doubtful is a time ratio above 1.4 or below 0.3, and on one thread also a time ratio that differs from the CPU ratio by
  more than a factor of 1.5: a query that needs the same CPU time but longer has waited for other work on the machine.
"""
import json
import os
import statistics

import engines

PAIRS, MORE_PAIRS = 3, 7


def path(name):
    return os.path.join(engines.HERE, "results", name + ".json")


class Saved:
    """All pairs of a file: `pairs[query, threads]` is a list of records with the times of [reference, ours]."""

    def __init__(self, name=None):
        self.pairs, self.checks, self.loads, self.commits = {}, {}, [], set()
        if name and os.path.exists(path(name)):
            with open(path(name)) as f:
                for line in filter(str.strip, f):
                    self.add(json.loads(line))

    def add(self, record):
        self.commits.add(record["commit"])
        self.checks.update(record["checks"])
        for p in record.get("pairs", []):
            self.pairs.setdefault((p["query"], p["threads"]), []).append(p)
            self.loads.append(p["load"])

    def valid(self, query, threads):
        """The pairs in which both engines gave a result."""
        return [p for p in self.pairs.get((query, threads), []) if None not in p["ms"]]

    def ratio(self, query, threads, what="ms"):
        """The median ratio, or None."""
        rs = [max(p[what][1], 0.1) / max(p[what][0], 0.1) for p in self.valid(query, threads)]
        return statistics.median(rs) if rs else None

    def median(self, query, threads, what, engine):
        xs = [p[what][engine] for p in self.pairs.get((query, threads), []) if p[what][engine] is not None]
        return statistics.median(xs) if xs else None

    def doubtful(self, query, threads):
        r = self.ratio(query, threads)
        if r is None:
            return False
        if not 0.3 <= r <= 1.4:
            return True
        return threads == 1 and not 1 / 1.5 <= r / self.ratio(query, threads, "cpu_ms") <= 1.5

    def missing(self, query, threads):
        """How many pairs the query still needs."""
        more = not query.startswith("h2o_window/") and any(self.doubtful(query, t) for t in threads)
        want = MORE_PAIRS if more else PAIRS
        return max(want - min(len(self.pairs.get((query, t), [])) for t in threads), 0)
