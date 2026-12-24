-- From Apache DataFusion, benchmarks/queries (Apache License 2.0).
SELECT id2, largest2_v2 FROM (
    SELECT id2, v2 AS largest2_v2,
           ROW_NUMBER() OVER (PARTITION BY id2 ORDER BY v2 DESC) AS order_v2
    FROM large WHERE v2 IS NOT NULL
) sub_query WHERE order_v2 <= 2;
