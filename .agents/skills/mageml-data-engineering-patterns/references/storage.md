# Data storage patterns

Pattern names from *Data Engineering Design Patterns*, Bartosz Konieczny (O'Reilly, 2025),
chapter 8. Summaries in our words; MageML mappings are MageML's.

| Pattern | The problem | In MageML | Watch out for |
| --- | --- | --- | --- |
| Horizontal Partitioner | Read and rewrite only the rows of a period or group | `partitions:` on the pipeline (a run and an output folder per day, hour or value); partitioned tables and partitioned Parquet in object storage or Delta | Too fine a partition makes many small files; uneven partitions skew work |
| Vertical Partitioner | Store columns read together apart from the rest | Split a wide output into tables by use (and by sensitivity) | Reading a whole row takes joins |
| Bucket | Colocate rows with the same high-cardinality key | The warehouse's clustering or bucketing (Snowflake clustering, BigQuery clustering, Hive buckets via Spark) | Changing buckets means rewriting |
| Sorter | Store data sorted so reads skip blocks | Sort before writing Parquet (Polars `sort`) or use the warehouse's sort keys (Redshift) | Sorting costs at write time |
| Metadata Enhancer | Let readers skip data using statistics | Parquet keeps per-column statistics; MageML's outputs and ColumnAtlas use them; run the database's `ANALYZE` after big loads | Stats must be refreshed after writes |
| Dataset Materializer | Precompute an expensive query as a table | A SQL block's table (written by the block, `replace` each run), or a dbt model (`mageml-dbt`) | Refresh cost and staleness: schedule it with the data it reads |
| Manifest | Know a dataset's files without listing storage | Table formats (Delta, Iceberg) keep manifests; prefer them over loose files for large datasets | Manifests grow; compact them |
| Normalizer | Store each fact once | Separate tables for entities, joined downstream | Queries join more |
| Denormalizer | Avoid joins at read time | A transformer writing a wide, joined table for readers | Updates must reach every copy; storage grows |
