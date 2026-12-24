-- From Apache DataFusion, benchmarks/queries (Apache License 2.0).
SELECT 1, "URL", COUNT(*) AS c FROM hits GROUP BY 1, "URL" ORDER BY c DESC LIMIT 10;
