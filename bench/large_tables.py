"""The tables of large.py: the same for the same seed and size.

`a` and `b` have rows from one range of numbers `u`, and most columns follow from `u`, so that many keys of different types join
them. `id` is the number of the row in its own table. `a` is sorted by `u`, `b` is not, and about half of its rows are in `a`.
"""
import os

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

A, B, BIG, EDGES = 800_000, 600_000, 3_000_000, 200_000


def text(prefix, numbers, width=0):
    s = pc.cast(pa.array(numbers), pa.string())
    if width:
        s = pc.utf8_lpad(s, width, "0")
    return pc.binary_join_element_wise(prefix, s, "")


def with_nulls(rng, a, share):
    return pc.if_else(pa.array(rng.random(len(a)) >= share), a, None)


def keyed(rng, u):
    """The columns that follow from `u`, and some random ones."""
    n = len(u)
    skew = np.minimum(rng.zipf(1.3, n), 1_000_000)
    v = rng.integers(-1000, 1000, n)
    return {
        "id": pa.array(np.arange(n)),
        "u": pa.array(u),
        # Unique texts: short ones, and long ones whose first 15 bytes are equal.
        "t": text("k", u),
        "tl": text("equal beginning ", u, 9),
        # Every 25th number is there twice.
        "near": text("n", np.where(u % 50 == 0, u + 1, u)),
        "tn": with_nulls(rng, text("k", u), 0.1),
        # Whole numbers that do not fit into one word together.
        "w1": pa.array(u * 9_000_000_007),
        "w2": pa.array(u * 9_000_000_011),
        "wn": with_nulls(rng, pa.array(u * 9_000_000_007), 0.1),
        # These fit until a late row has a large value.
        "late": pa.array(np.where(u % 700_001 == 700_000, 1 << 40, u % 3)),
        "third": pa.array(u // 3),
        "day": pa.array((u % 20_000).astype(np.int32)).cast(pa.date32()),
        "at": pa.array(u * 1_000_003).cast(pa.timestamp("us")),
        "dec": pa.array(u * 7).cast(pa.decimal128(19, 0)).cast(pa.decimal128(21, 2)),
        "f": pa.array(u / 4),
        "c": pc.binary_join_element_wise("category ", pc.cast(pa.array(rng.integers(0, 40, n) ** 2 // 40), pa.string()), ""),
        "skew": pa.array(skew),
        "v": pa.array(v),
        "x": with_nulls(rng, pa.array(v / 4), 0.05),
        "yes": with_nulls(rng, pa.array(v % 3 == 0), 0.05),
    }


def make(where, seed, size):
    """The directory with the tables, which are made if they are not there."""
    out = "%s/tables-%d-%g" % (where, seed, size)
    if os.path.exists(out + "/done"):
        return out
    os.makedirs(out, exist_ok=True)
    rng = np.random.default_rng(seed)
    n_a, n_b, n_big, n_edges = (max(1000, int(n * size)) for n in (A, B, BIG, EDGES))
    pq.write_table(pa.table(keyed(rng, np.arange(n_a))), out + "/a.parquet", row_group_size=150_000)
    ub = rng.permutation(n_a + n_b // 2)[:n_b]
    pq.write_table(pa.table(keyed(rng, ub)), out + "/b.parquet", row_group_size=100_000, compression="zstd")
    k = rng.integers(0, n_big // 2, n_big)
    pq.write_table(pa.table({
        "id": pa.array(np.arange(n_big)), "k": pa.array(k), "t": text("big", k), "w": pa.array(k * 3_000_000_019 - 2**50),
        "few": pa.array(rng.integers(0, 1000, n_big)), "v": pa.array(rng.integers(0, 10**6, n_big)), "x": pa.array(rng.integers(-10**6, 10**6, n_big) / 8),
    }), out + "/big.parquet", row_group_size=500_000)
    # A forest: each node but the first few has a parent.
    child = rng.permutation(n_edges) + 1
    pq.write_table(pa.table({
        "id": pa.array(np.arange(n_edges)), "child": text("node ", child), "parent": text("node ", child // 5), "n": pa.array(child),
    }), out + "/edges.parquet")
    open(out + "/done", "w").close()
    return out


def create(data):
    """Statements that make the tables known. `sorted` is `a` once more, with its order declared."""
    made = ["CREATE EXTERNAL TABLE %s STORED AS PARQUET LOCATION '%s/%s.parquet'" % (t, data, t) for t in ("a", "b", "big", "edges")]
    return made + ["CREATE EXTERNAL TABLE sorted STORED AS PARQUET WITH ORDER (u) LOCATION '%s/a.parquet'" % data]
