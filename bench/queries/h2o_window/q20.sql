-- From Apache DataFusion, benchmarks/queries (Apache License 2.0).
SELECT pkey, largest_v2 FROM (
    SELECT (id3 % 1000) AS pkey, v2 AS largest_v2,
           RANK() OVER (PARTITION BY (id3 % 1000) ORDER BY (v2 % 10) DESC) AS rk_v2
    FROM large WHERE v2 IS NOT NULL
) sub_query WHERE rk_v2 <= 2;
