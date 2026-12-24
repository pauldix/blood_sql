-- From Apache DataFusion, benchmarks/queries (Apache License 2.0).
SELECT pkey, largest_v2 FROM (
    SELECT (id3 % 1000) AS pkey, v2 AS largest_v2,
           DENSE_RANK() OVER (PARTITION BY (id3 % 1000) ORDER BY (v2 % 10) DESC) AS dr_v2
    FROM large WHERE v2 IS NOT NULL
) sub_query WHERE dr_v2 <= 2;
