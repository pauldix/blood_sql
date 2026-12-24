SELECT count(*), count(dim.k), sum(m.f) FROM m LEFT JOIN dim ON m.g1m = dim.k;
