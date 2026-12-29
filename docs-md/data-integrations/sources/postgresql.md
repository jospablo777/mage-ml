# PostgreSQL

![PostgreSQL](https://user-images.githubusercontent.com/78053898/198754309-2ef713a7-62c8-4ea8-9ebb-8c24ed038cb3.png)

<br/>

## Configuration

To set up the PostgreSQL source, provide the following connection parameters:

| Key                 | Description                                                                                      | Sample Value               |
| ------------------- | ------------------------------------------------------------------------------------------------ | --------------------------- |
| `database`          | Name of the database you want to extract data from.                                               | `demo`                       |
| `host`              | Hostname of your PostgreSQL database.                                                             | `db.bit.io`                  |
| `password`          | Password for the PostgreSQL user.                                                                 | `abc123...`                  |
| `port`              | Port number where the database is accessible (typically `5432`).                                  | `5432`                       |
| `schema`            | Schema containing the tables you want to extract.                                                 | `public`                     |
| `username`          | Username with permissions to read and write from the specified schema.                            | `guest`                      |
| `replication_slot`  | Logical replication slot name for Change Data Capture (CDC).                                       | `mage_slot`                  |
| `publication_name`  | Logical replication publication name for CDC.                                                     | `mage_pub`                   |

<br/>

### Optional Configuration

| Key                 | Description                                                                                      | Sample Value |
| ------------------- | ------------------------------------------------------------------------------------------------ | ------------ |
| `batch_fetch_limit` | Number of rows to fetch per batch (default is 50,000). Each batch is a query from the last bookmark; see [Batches](#batches). | `50000`      |
| `logical_poll_total_seconds` | `LOG_BASED` streams: seconds a sync waits without a change before it stops (default 60). From PostgreSQL 14 a sync waits up to an hour, or this long when longer, for the changes committed before it started; see [How the source reads](#how-the-source-reads). | `60` |

<br/>

### A tap-postgres config

From 0.7.0 the source and the destination also read singer-io tap-postgres's names for the
same settings:

| tap-postgres | Read as |
| --- | --- |
| `dbname` | `database` |
| `user` | `username` |
| `filter_schemas` with one schema | `schema` (the source reads one schema; several are refused by name) |
| `ssl` on | `sslmode: require` |

A MageML name given as well wins. `logical_poll_total_seconds` is read under the same name.
The tap's other tuning of its own reads (`itersize`, `max_run_seconds`, `break_at_end_lsn`)
is not needed and not read.

## How the source reads

The source runs on the engine (`mage-service`), installed with
`uv pip install "mage-ml[integrations]"` (Linux x86_64 and aarch64, macOS on Apple
silicon). Its output is, line for line, what MageML's Python program wrote (but for the
exact-number format of `numeric` and `decimal` columns, below), which it
replaced; it is faster and lighter, and it heals. Measured on 1M rows of 8 columns
(PostgreSQL 17 in Docker, Apple silicon):

| | Python program (removed) | Engine |
| --- | --- | --- |
| 1M rows | 30.1 s, 229 MB | 1.2 s, 20 MB |
| 10 rows | 0.31 s, 142 MB | 0.01 s, 18 MB |

- A batch's rows are read with one `COPY (SELECT ...) TO STDOUT`, without pages or pauses
  between them, and written into the block's output file directly.
- When the connection is lost (a failover, a restart), it connects again after 1, 2, 4, 8
  and 16 seconds and continues after the last row it wrote, when the stream has key or
  unique columns to order by; each retry is a WARNING line with its cause.
  `MAGE_SINGER_RETRIES` and `MAGE_SINGER_RETRY_SECONDS` change how many and how soon.
- A value it cannot read names its stream, row and column. Range columns (`int4range`,
  `daterange`, ...) are written as their text; the Python source failed on them.
- Discovery (the streams and their columns), record counts, sample data and connection
  tests run on the engine too, and streams with `auto_add_new_fields` are discovered again
  at the start of each sync, their new columns added and selected. A discovery that fails on something
  that may pass (a deadlock, a lost connection) is tried again like a read. Sample data shows each
  value as the sync writes it (dates and decimals as their text and numbers, JSON columns
  as objects); the Python source's sample failed on `uuid` and `bytea` columns.
- `LOG_BASED` streams: see
  [How log-based replication works](#how-log-based-replication-works).

### Batches

An `INCREMENTAL` stream reads in batches of `batch_fetch_limit` rows, each a query ordered
by the replication key from the last bookmark. With key properties, a batch after the first
continues after the last row of the one before (the replication key, then the keys), so a
row updated during the run moves no other row out of a batch; an index on the replication
key then serves each batch from its start (a late batch of 2,000,000 rows: 14 ms, against
160 ms at an offset). Without an index on the replication key,
each batch reads the whole table, so a smaller batch multiplies the time; memory hardly
depends on it. A PostgreSQL to PostgreSQL pipeline of 10,000,000 rows on one machine:

| Batch | Index on the key | Time | Memory of the server and its processes |
| --- | --- | --- | --- |
| 50,000 (default) | no | 197 s | 1.31 GB |
| 10,000 | no | 910 s | 1.29 GB |
| 10,000 | yes | 427 s | 1.29 GB |

Every row arrived once in each, and 1,000,000 rows peaked at 1.27 GB too.

## Change Data Capture (CDC)

MageML supports 2 types of change data capture with PostgreSQL:

1. Batch query
1. Log replication

![](https://user-images.githubusercontent.com/78053898/198754309-2ef713a7-62c8-4ea8-9ebb-8c24ed038cb3.png)

### Batch query

MageML will query PostgreSQL in batches using `SELECT`, `WHERE`, and `ORDER BY`
statements.

### Log replication

MageML supports **Change Data Capture (CDC)** for PostgreSQL using **logical replication**.
It tracks inserts, updates, and deletes without full table reloads.
MageML reads PostgreSQL’s Write-Ahead Log (WAL) and applies the changes to the
destination: it inserts new records, updates existing ones, and marks deleted ones.

#### Setup in PostgreSQL

1. Enable logical replication in Postgres config
    1. Local Postgres
        1. Open the `postgresql.conf` file. Here is an example location on Mac OSX:
            `/Users/<user>/Library/Application Support/Postgres/var-14/postgresql.conf`.
        1. Under the settings section, change the value of `wal_level` to `logical`. The line in your
        `postgresql.conf` file should look like this:
            ```text
            wal_level = logical
            ```
        1. Restart the PostgreSQL service or database. You can do this via the PostgreSQL app or if you’re
        on Linux, run the following commands:
            ```bash
            sudo service postgresql stop
            sudo service postgresql start
            ```
        1. Run the following query in your PostgreSQL database: `SHOW wal_level`. The result should be:

            | `wal_level` |
            | --- |
            | `logical` |
    1. AWS RDS/Aurora
        1. Follow this [doc](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/AuroraPostgreSQL.Replication.Logical.html#AuroraPostgreSQL.Replication.Logical.Configure)
            to set up PostgreSQL logical replication for an Aurora PostgreSQL DB cluster
        1. Logical replication for AWS RDS (PostgreSQL) can be set up in a similar way with the Aurora cluster.
    2. Azure Database for PostgreSQL
        1. Azure Database for PostgreSQL supports logical replication for **Flexible Server** and **Single Server** deployments.
        2. Follow this [Azure guide](https://learn.microsoft.com/en-us/azure/postgresql/flexible-server/concepts-logical-replication) to enable logical replication on Azure PostgreSQL Flexible Server.
        3. Make sure the following parameters are set in the Azure portal:
            - `wal_level` = `logical`
            - `max_replication_slots` ≥ 1
            - `max_wal_senders` ≥ 1
        4. Grant replication privileges to your user:

            ```sql
            ALTER ROLE <username> WITH REPLICATION;
            ```
        5. Azure also requires that you configure firewall rules to allow your MageML server or IP range to access the PostgreSQL server.
        6. For more detailed instructions, see: [Set up logical replication on Azure PostgreSQL](https://learn.microsoft.com/en-us/azure/postgresql/flexible-server/concepts-logical-replication).

1. Run the following command in PostgreSQL to create a replication slot:
    ```sql
    SELECT pg_create_logical_replication_slot('mage_slot', 'pgoutput');
    ```

    <sub>The replication slot name `mage_slot` quoted is used as an example in the guide. The actual replication slot name should be unique for each pipeline source. </sub>

    The result should looking something like this:

    | `pg_create_logical_replication_slot` |
    | --- |
    | `(mage_slot,0/51A80778)` |

1. Create a publication for all tables or for 1 specific table using the following commands:
    ```sql
    CREATE PUBLICATION mage_pub FOR ALL TABLES;
    ```

    <sub>`mage_pub` is the default `publication_name` in MageML’s [code](https://github.com/jospablo777/mage-ml/blob/main/mage_integrations/mage_integrations/sources/postgresql/__init__.py). Set `publication_name` to use another publication.</sub>

    or for 1 table:

    ```sql
    CREATE PUBLICATION mage_pub FOR TABLE some_schema.some_table_name;
    ```

    <sub>Replace `some_schema` with the schema of the table and `some_table_name` with the name
    of the table you want to replicate.</sub>

    Run the following command to add or remove a table from publication.
    ```sql
    ALTER PUBLICATION mage_pub ADD/DROP TABLE table_name;
    ```

1. Verify that the publication was created successfully by running the following command in PostgreSQL:
    ```sql
    SELECT * FROM pg_publication_tables;
    ```

    The result should looking something like this:

    | `pubname` | `schemaname` | `tablename` |
    | --- | --- | --- |
    | `mage_pub` | `public` | `users` |

1. Grant the database user permission to read the replication slot:
    ```sql
    ALTER ROLE <username> WITH REPLICATION;
    ```
<br />

#### Create data integration pipeline in MageML

Follow this [guide to create a data integration pipeline](../../guides/data-integration-pipeline.md)
in MageML.

However, choose <b>PostgreSQL</b> as the source and choose <b>`LOG_BASED`</b> as the
replication method.

#### How log-based replication works

- Discovery gives `numeric` and `decimal` columns `"format": "decimal"` beside their
  `number` type: the PostgreSQL destination makes such a column `numeric` in a new table,
  so the copy keeps every digit; other destinations treat it as any number.
- The first sync reads the whole table (with a replication key, as an `INCREMENTAL`
  stream) and bookmarks the slot's confirmed position as `lsn`. Each later sync reads the
  changes after the bookmark: inserts and updates, and deletes, which have
  `_mage_deleted_at` set. Records have the types of the columns, as a full sync's, and
  each has its change's log position in `lsn`.
- A sync confirms to PostgreSQL only the bookmark it starts from, which the previous sync
  completed. If a destination fails, the next sync reads the same changes again.
- From PostgreSQL 14, a sync stops as soon as it has read the changes committed before it
  started, however long the server takes to send them, up to an hour without a change
  (`logical_poll_total_seconds` when longer): PostgreSQL decodes a transaction whole before
  it sends any of its changes, and again for each new connection. Older versions stop after
  `logical_poll_total_seconds` (default 60) without a change.
- With unique constraints and the `UPDATE` conflict method, the destination keeps the
  last change of each key in a batch. A delete marks the row as deleted and keeps its
  values. When an update changes the stream's key, the row of the old key is marked as
  deleted. With `REPLICA IDENTITY FULL`, the key is still the stream's key properties: an
  update that keeps it is an update (the Python source wrote it as a delete and an
  insert).
- Without unique constraints (a table without a key, and no unique columns in the
  catalog) each change is a row of its own: an update adds the new values as a row, and a delete adds a row with
  `_mage_deleted_at` set; no earlier row is changed. The destination table is then a log of
  changes: its latest row per key, with `_mage_deleted_at` empty, is the table's state.
- Values an update leaves unchanged and PostgreSQL stores out of line (TOAST), such as
  long text, are not in the log; the source reads them from the table by primary key,
  also when the update changes the key (the Python source wrote null over them then).
  For tables without a primary key, run `ALTER TABLE ... REPLICA IDENTITY FULL`.
- A sync whose replication connection is lost (a restart, a failover) connects again and
  continues after the last change it wrote, so each change is written once.
- `TRUNCATE` is not replicated: the log says so when the stream's table is truncated.
- A table renamed or dropped while it is a `LOG_BASED` stream stops the sync with an error
  that says so, after writing its changes up to the rename or drop. Changes after a rename
  are never skipped: discover the source again and select the table by its new name (a new
  stream, copied in full), or take the stream out of the catalog. Until then the
  replication slot keeps the server's write-ahead log, so act on the error soon.

The [PostgreSQL changes tutorial](../../guides/postgres-log-based.md) copies a table, then its
changes.

<br />

#### Testing pipeline end-to-end

Once you’ve created the pipeline, add a few rows into your PostgreSQL table that you just
created a logical replication for.

You can use the `INSERT` command to add rows. For example:

```sql
INSERT INTO some_schema.some_table_name
VALUES (1, 2, 3)
```

<sub>
  Replace `some_schema` with the schema of the table and `some_table_name` with the name
  of the table you want to replicate.
</sub>

<sub>
  Change the `VALUES` to match the columns in your table.
</sub>

##### Verify replication logs being created

Run the following commands in PostgreSQL to check for new logs:

```sql
SELECT
  *
FROM pg_logical_slot_peek_binary_changes('mage_slot', null, null, 'proto_version', '1', 'publication_names', 'mage_pub');
```

##### Run sync

After you added a few new rows, [create a trigger](../../orchestration/triggers/triggering-pipelines.md#creating-a-new-trigger)
to start running your pipeline and begin syncing data.

<br />

## What is PostgreSQL?

[PostgreSQL](https://www.postgresql.org/) is an open-source relational database system.

Common use cases include:

- Transactional applications
- Analytical workloads
- Hybrid OLTP + OLAP systems
- Data warehousing
- Business intelligence (BI) and reporting pipelines

<br/>
