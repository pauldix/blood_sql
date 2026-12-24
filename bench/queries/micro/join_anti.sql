SELECT count(*), sum(f) FROM m WHERE NOT EXISTS (SELECT 1 FROM dim WHERE dim.k = m.g1m);
