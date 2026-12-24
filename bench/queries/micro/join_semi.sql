SELECT count(*), sum(f) FROM m WHERE g1m IN (SELECT k FROM dim WHERE cat < 50);
