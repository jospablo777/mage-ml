# Other databases and stores

The databases without a skill of their own. PostgreSQL, MySQL, DuckDB, Snowflake and
ClickHouse have one each (`mageml-postgres`, `mageml-mysql`, `mageml-duckdb`,
`mageml-snowflake`, `mageml-clickhouse`); object storage is `mageml-object-storage`; Db2 is
in `mageml-ibm-cloud`; Kafka in `mageml-kafka`.

Profile keys go in `io_config.yaml`, values from `env_var()` or secrets (SKILL.md). A
Python block opens a profile with the class `.with_config(ConfigFileLoader(path, profile))`,
as in SKILL.md.

| Store | Extra | Profile keys | Python class (`mage_ai.io.<module>`) | SQL blocks | Other languages |
| --- | --- | --- | --- | --- | --- |
| SQL Server | `mssql` | `MSSQL_HOST`, `MSSQL_PORT`, `MSSQL_DATABASE`, `MSSQL_SCHEMA`, `MSSQL_USER`, `MSSQL_PASSWORD` | `mssql.MSSQL` | yes | Rust `mage::mssql` |
| BigQuery | `bigquery` | `GOOGLE_SERVICE_ACC_KEY_FILEPATH` or `GOOGLE_SERVICE_ACC_KEY` | `bigquery.BigQuery` | yes | |
| Redshift | `redshift` | `REDSHIFT_HOST`, `REDSHIFT_PORT`, `REDSHIFT_DBNAME`, `REDSHIFT_SCHEMA`, `REDSHIFT_DBUSER`; IAM: `REDSHIFT_CLUSTER_ID`, `REDSHIFT_IAM_PROFILE`; or `REDSHIFT_TEMP_CRED_USER` and `_PASSWORD` | `redshift.Redshift` | yes | R `db_connect("redshift")` |
| Trino | `trino` | `TRINO_HOST`, `TRINO_PORT`, `TRINO_CATALOG`, `TRINO_SCHEMA`, `TRINO_USER`, `TRINO_PASSWORD` | `trino.Trino` | yes | |
| Oracle | `oracle` | `ORACLEDB_HOST`, `ORACLEDB_PORT`, `ORACLEDB_SERVICE`, `ORACLEDB_USER`, `ORACLEDB_PASSWORD`, `ORACLEDB_MODE` | `oracledb.OracleDB` | no | |
| Druid | `druid` | `DRUID_HOST`, `DRUID_PORT`, `DRUID_PATH`, `DRUID_SCHEME`, `DRUID_USER`, `DRUID_PASSWORD` | `druid.Druid` | yes | |
| Pinot | `pinot` | `PINOT_HOST`, `PINOT_PORT`, `PINOT_PATH`, `PINOT_SCHEME`, `PINOT_USER`, `PINOT_PASSWORD` | `pinot.Pinot` | no | |
| MongoDB | `mongodb` | `MONGODB_CONNECTION_STRING`, or `MONGODB_HOST`, `MONGODB_PORT`, `MONGODB_USER`, `MONGODB_PASSWORD`; `MONGODB_DATABASE`, `MONGODB_COLLECTION` | `mongodb.MongoDB` | no | Rust `mage::mongodb` |
| Chroma | `chroma` | `CHROMA_PATH`, `CHROMA_COLLECTION` | `chroma.Chroma` | no | |
| Qdrant | `qdrant` | `QDRANT_PATH`, `QDRANT_COLLECTION` | `qdrant.Qdrant` | no | |
| Weaviate | (the `weaviate-client` package) | `WEAVIATE_ENDPOINT`, `WEAVIATE_INSTANCE_API_KEY`, `WEAVIATE_INFERENCE_API_KEY`, `WEAVIATE_COLLECTION` | `weaviate.Weaviate` | no | |
| Elasticsearch, OpenSearch | `streaming` | Sink settings in the stream's YAML | | no | Stream sinks (`mageml-stream-pipeline`) |

Syncs (integration pipelines) reach more sources and destinations than this table, each
with its own settings: `mageml-data-integration`.

## Notes per store

- **SQL Server**: pymssql (FreeTDS in its wheels) is the default; no ODBC driver to
  install. `mage-ml[mssql-odbc]` and `MSSQL_DRIVER` only when an ODBC driver is required.
  Change capture: `mageml-cdc`.
- **BigQuery**: the service account needs BigQuery Job User and data roles on the datasets.
  Queries bill bytes scanned (`mageml-optimize-pipeline`, references/cost.md).
- **Redshift**: prefer IAM credentials over a stored password. Row inserts are slow: for
  large loads, write Parquet to S3 and `COPY` it in with a raw SQL block (`mageml-sql-blocks`).
- **Trino**: the catalog decides the connector (Hive, Iceberg, PostgreSQL); write support
  depends on it.
- **MongoDB**: documents come back as rows with nested values as dicts or lists; flatten in
  the block that loads them (`mageml-transform-data`). Log-based reads: `mageml-cdc`.
- **Vector stores**: Chroma and Qdrant open a local store folder at `*_PATH` (Qdrant keeps
  it in memory without one); a server-hosted store needs its own client in the block. The
  collections hold embeddings a block computed. Store the model and its version with them, so queries embed
  the same way.

## Check it

```bash
mage run <project> <pipeline> --block-uuid <loader>
```

A loader that runs `SELECT 1` (or lists one collection) through the profile proves the
host, credentials and TLS before real queries.
