SELECT dim.cat, count(*), sum(m.f) FROM m JOIN dim ON m.g1m = dim.k GROUP BY dim.cat;
