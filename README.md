# blood_sql

A SQL parser and vectorized query engine written in [Blood](https://github.com/anomalyco/blood).
It reads Parquet, Arrow, CSV and JSON and returns Arrow record batches.

Early work in progress. See [docs/architecture.md](docs/architecture.md).

SQL behaviour follows [Apache DataFusion](https://github.com/apache/datafusion), whose sqllogictest suite is the acceptance test.
Parts are ported from DataFusion, sqlparser-rs and arrow-rs (Apache License 2.0); see `NOTICE`.
