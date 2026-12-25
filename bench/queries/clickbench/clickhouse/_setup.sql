-- For ClickHouse: the day number becomes a date by another function.
CREATE EXTERNAL TABLE hits_raw STORED AS PARQUET LOCATION '{data}/hits.parquet';
CREATE VIEW hits AS SELECT * EXCEPT ("EventDate"), toDate("EventDate") AS "EventDate" FROM hits_raw;
