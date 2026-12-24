CREATE EXTERNAL TABLE x STORED AS PARQUET LOCATION '{data}/h2o/join_x.parquet';
CREATE EXTERNAL TABLE small STORED AS PARQUET LOCATION '{data}/h2o/join_small.parquet';
CREATE EXTERNAL TABLE medium STORED AS PARQUET LOCATION '{data}/h2o/join_medium.parquet';
CREATE EXTERNAL TABLE large STORED AS PARQUET LOCATION '{data}/h2o/join_large.parquet';
