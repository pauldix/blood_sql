-- From Apache DataFusion, benchmarks/queries (Apache License 2.0).
SELECT pk, largest2_v2 FROM (
    SELECT id3 % 100000 AS pk, v2 AS largest2_v2,
           ROW_NUMBER() OVER (PARTITION BY id3 % 100000 ORDER BY v2 DESC) AS order_v2
    FROM large WHERE v2 IS NOT NULL
) sub_query WHERE order_v2 <= 2;
