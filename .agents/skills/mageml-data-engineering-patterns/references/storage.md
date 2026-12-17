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

## Decisions and traps

- **Partition by what has few values and is in every filter**: the day or hour of the
  event. Partitioning by user or device id makes millions of tiny partitions, slow listings
  and small files. For a high-cardinality column that queries filter on, bucket or sort
  instead.
- **A layout is hard to change.** Changing the partition key, the bucket count or the
  bucket column means rewriting the dataset. Choose for the data you will have in two years.
- **Sorted data is only sorted where it was written sorted.** New files are unsorted until a
  maintenance job sorts them; a sort key of two columns helps only queries that filter on
  the first.
- **Statistics go stale quietly.** A planner with old statistics picks bad plans after a big
  load. Run the database's `ANALYZE` after bulk writes.
- **A precomputed table is a second pipeline**: it costs a refresh, it can be stale, and it
  can show data to someone who may not read one of its sources. Refresh it incrementally
  where the data only grows, schedule it after what it reads, and give it its own access
  rules.
- **Normalized or wide is a choice about who pays.** Separate tables keep each fact once and
  make every reader join; a wide table reads fast and makes every change of a repeated value
  an update of many rows. A wide table declared as a snapshot ("as it was on this day")
  never needs those updates.
- **Don't list storage to find your data.** Listing a bucket prefix with thousands of files
  on every run is the slow, billed part: use a table format, which records its files, or
  keep the list of written files beside the data.
