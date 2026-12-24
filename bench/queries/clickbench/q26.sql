-- From Apache DataFusion, benchmarks/queries (Apache License 2.0).
SELECT "SearchPhrase" FROM hits WHERE "SearchPhrase" <> '' ORDER BY "EventTime", "SearchPhrase" LIMIT 10;
