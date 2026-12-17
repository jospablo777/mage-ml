# Files and object storage with DuckDB

DuckDB reads Parquet, CSV and JSON files as tables, locally and from S3-compatible storage,
and writes them with `COPY`. In MageML that makes a lakehouse on files: SQL blocks read the
raw files, write clean Parquet, and keep only what needs a database in the DuckDB file.

## Read

```sql
-- Every day's file, with the file each row came from.
SELECT *, filename
FROM read_parquet('data/orders/*.parquet', filename = true, union_by_name = true)
```

| Need | Write |
| --- | --- |
| One file, a glob, a list | `read_parquet('a.parquet')`, `'data/*/*.parquet'`, `['a.parquet', 'b.parquet']` |
| Files whose columns differ | `union_by_name = true` |
| Folders named `day=2026-12-01/` as a column | `hive_partitioning = true` (typed: dates come back as DATE) |
| CSV with its types guessed | `read_csv('data/orders.csv')`; fix a column with `types = {'id': 'BIGINT'}` |
| JSON lines | `read_json('data/events.jsonl', format = 'newline_delimited')` |
| Only some files of a partitioned folder | filter on the partition column: `WHERE day >= DATE '2026-12-01'` reads only those folders |

Relative paths start at the MageML project in every block. Parquet keeps types; CSV and JSON
are guessed from a sample, so check types in a test of the next block, or set them.

## Write

Writing needs `COPY`, which goes in a raw SQL block (`use_raw_sql: true`):

```sql
-- Clean orders as Parquet, one folder per day, Zstandard compressed.
COPY (
    SELECT order_id, day, amount
    FROM read_csv('data/raw/orders.csv')
    WHERE amount IS NOT NULL
)
TO 'data/orders_clean' (
    FORMAT parquet, COMPRESSION zstd, PARTITION_BY (day), OVERWRITE_OR_IGNORE true
);
```

- `OVERWRITE_OR_IGNORE true` replaces the files of the partitions in the data. A partition
  no longer in the data keeps its old folder, and readers still see its rows (`OVERWRITE
  true` left it too, on DuckDB 1.5.6): delete the folder first for a full rebuild, or write
  one partition per run (`WHERE day = DATE '{{ variables("day") }}'`, with the variable
  checked first).
- From Python, `duck.load(..., polars=True)` then Polars' `write_parquet`, or DuckDB's
  `con.sql(q).write_parquet(path)`.

## S3 and S3-compatible storage

DuckDB's `httpfs` extension reads `s3://` paths; DuckDB installs and loads it on first use
(the machine needs internet access the first time, or an extension directory prepared ahead).

**Credentials from the environment.** With `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and
`AWS_REGION` in the server's environment, any DuckDB block reads AWS S3 directly:

```sql
SELECT day, SUM(amount) AS revenue
FROM read_parquet('s3://shop-lake/orders/*/*.parquet', hive_partitioning = true)
GROUP BY day
```

Keys in the environment stay out of the SQL text, which MageML prints in logs.
Avoid writing keys into SQL with `{{ mage_secret_var(...) }}`.

**Other endpoints** (MinIO, Ceph, R2, a local store) need settings on the connection. In
the profile they reach every block that uses it, in every language (since 0.9.4):

```yaml
lake:
  DUCKDB_DATABASE: data/lake.duckdb
  DUCKDB_SETTINGS:
    s3_endpoint: minio.internal:9000
    s3_url_style: path
    s3_use_ssl: false   # only for a store without TLS on a private network
```

At the top of a raw block they hold for that block only:

```sql
SET s3_endpoint = 'minio.internal:9000';
SET s3_url_style = 'path';
SET s3_use_ssl = false;   -- only for a store without TLS on a private network
COPY (SELECT * FROM read_parquet('s3://lake/orders/*.parquet'))
TO 'data/orders_local.parquet' (FORMAT parquet);
```

DuckDB secrets do the same in one statement and support the AWS credential chain
(profiles, SSO, roles, instance metadata):

```sql
CREATE SECRET lake (
    TYPE s3, PROVIDER credential_chain, CHAIN 'env',
    ENDPOINT 'minio.internal:9000', URL_STYLE 'path', REGION 'us-east-1'
);
```

A secret made this way lasts for the connection, so one raw block both creates it and uses
it. `CREATE PERSISTENT SECRET` stores it in plain text under `~/.duckdb`, readable by
anything that runs as that user: prefer the environment.

Python blocks that need a bucket's files without SQL use the profile's object storage
clients instead (`mageml-connect-data`).

## When files, when the DuckDB file

| Keep in Parquet files | Keep in the DuckDB file |
| --- | --- |
| Raw and cleaned data other tools also read | Tables blocks update in place (upserts) |
| Data partitioned by day, read a few days at a time | Small lookup and dimension tables |
| Anything over a few GB that is appended to | Results the next blocks query many times |

A database file has one writer at a time; Parquet folders can be written by different
blocks to different partitions.

Sources: DuckDB documentation (https://duckdb.org/docs/2.0/), the Parquet, CSV, JSON,
httpfs and S3 API pages.
