-- From Apache DataFusion, benchmarks/queries (Apache License 2.0).
SELECT id3, MAX(v1) - MIN(v2) AS range_v1_v2 FROM x GROUP BY id3;
