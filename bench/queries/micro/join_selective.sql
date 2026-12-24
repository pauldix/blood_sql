SELECT count(*), sum(m.f) FROM m JOIN dim ON m.g1m = dim.k WHERE dim.cat = 42;
