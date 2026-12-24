SELECT i, g1k, row_number() OVER (PARTITION BY g1k ORDER BY f, i) AS n FROM m WHERE r < 200000;
