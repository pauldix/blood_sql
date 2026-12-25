-- For ClickHouse: another name for the function.
SELECT "UserID", extract(minute FROM toDateTime("EventTime", 'UTC')) AS m, "SearchPhrase", COUNT(*) FROM hits GROUP BY "UserID", m, "SearchPhrase" ORDER BY COUNT(*) DESC LIMIT 10;
