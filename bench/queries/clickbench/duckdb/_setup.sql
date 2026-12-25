-- For DuckDB: the day number becomes a date by another expression.
CREATE EXTERNAL TABLE hits_raw STORED AS PARQUET LOCATION '{data}/hits.parquet';
CREATE VIEW hits AS SELECT * EXCLUDE ("EventDate"), DATE '1970-01-01' + CAST("EventDate" AS INTEGER) AS "EventDate" FROM hits_raw;
