-- From Apache DataFusion, benchmarks/queries (Apache License 2.0).
SELECT pk, largest_v2 FROM (
    SELECT (id3 % 100000) AS pk, v2 AS largest_v2,
           DENSE_RANK() OVER (PARTITION BY (id3 % 100000) ORDER BY v2 DESC) AS dr_v2
    FROM large WHERE v2 IS NOT NULL
) sub_query WHERE dr_v2 <= 2;
