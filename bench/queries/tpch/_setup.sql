CREATE EXTERNAL TABLE lineitem STORED AS PARQUET LOCATION '{data}/tpch_sf1/lineitem.parquet';
CREATE EXTERNAL TABLE orders STORED AS PARQUET LOCATION '{data}/tpch_sf1/orders.parquet';
CREATE EXTERNAL TABLE customer STORED AS PARQUET LOCATION '{data}/tpch_sf1/customer.parquet';
CREATE EXTERNAL TABLE part STORED AS PARQUET LOCATION '{data}/tpch_sf1/part.parquet';
CREATE EXTERNAL TABLE partsupp STORED AS PARQUET LOCATION '{data}/tpch_sf1/partsupp.parquet';
CREATE EXTERNAL TABLE supplier STORED AS PARQUET LOCATION '{data}/tpch_sf1/supplier.parquet';
CREATE EXTERNAL TABLE nation STORED AS PARQUET LOCATION '{data}/tpch_sf1/nation.parquet';
CREATE EXTERNAL TABLE region STORED AS PARQUET LOCATION '{data}/tpch_sf1/region.parquet';
