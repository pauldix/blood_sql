-- For ClickHouse: its avg of BIGINT adds in 64 bits, which overflows.
SELECT AVG(toFloat64("UserID")) FROM hits;
