-- For ClickHouse: its median estimates from 8192 values of a group; this function is the exact median of SQL.
SELECT id4, id5, quantileExactInclusive(0.5)(v3) AS median_v3, STDDEV_SAMP(v3) AS sd_v3 FROM x GROUP BY id4, id5;
