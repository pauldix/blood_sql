-- From Apache DataFusion, benchmarks/queries (Apache License 2.0).
SELECT id1, id2, SUM(v1) AS v1 FROM x GROUP BY id1, id2;
