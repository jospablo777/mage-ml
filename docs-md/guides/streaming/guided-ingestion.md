# Copy a database and keep it in step

*Guided ingestion: a PostgreSQL or MySQL database's tables copied into PostgreSQL or ClickHouse and kept in sync by change capture.*

The **Ingestion** page, in the left navigation, sets up a sync from a PostgreSQL or MySQL
database into PostgreSQL or ClickHouse: the tables you choose are copied, then every insert,
update and delete follows within seconds. It checks both servers, shows a sample, says what the sync will do, and
creates a streaming pipeline you can read, run from its Run tab and export as a service.

## Steps

| Step | What it checks or asks |
| --- | --- |
| Source | PostgreSQL: `wal_level` is `logical`, the user may replicate (`REPLICATION`), a replication slot is free. MySQL: the binary log is on with `binlog_format=ROW`, `binlog_row_image=FULL` and `binlog_row_metadata=FULL`, compression and partial JSON off, and the user has REPLICATION SLAVE and REPLICATION CLIENT. Then each table with its primary key and size |
| Tables | Choose them. A table cannot be chosen, and says why, without a primary key (rows upsert and delete by it), or with `REPLICA IDENTITY NOTHING` (once published, its updates and deletes would fail on the source) or `USING INDEX` (its deletes would not carry the key). Two tables of the same name in different schemas go in separate syncs, as both would be written to one table. **Sample** shows its first rows |
| Destination | PostgreSQL (the same server as a PostgreSQL source, or another) or ClickHouse; the schema (PostgreSQL) or the connection's database (ClickHouse, made when missing), and a prefix for the copies' names; whether a deleted row is deleted or, in PostgreSQL, kept with `_mage_deleted_at` |
| Review | What the sync will do, in sentences: copy, keys, deletes, new columns, restarts |
| Create | The pipeline; the passwords become project secrets |
| Run | Start it on the local engine from the page and watch the copy table by table, as on the pipeline's Run tab |

## What the pipeline is

A change capture source and a PostgreSQL sink in mirror mode:

```yaml
# source
connector_type: postgres
host: db.example.com
database: shop
user: replicator
password: "{{ mage_secret_var('sync_shop_source_password') }}"
replication_slot: mageml_sync_shop
publication_name: mageml_sync_shop
tables: [public.orders, public.customers]
snapshot: initial
```

```yaml
# copy
connector_type: postgres
host: warehouse.example.com
database: analytics
username: loader
password: "{{ mage_secret_var('sync_shop_destination_password') }}"
schema: raw
table: "copy_{_mage_table}"
mirror:
  key: {orders: [id], customers: [id]}
  deletes: delete
```

- `snapshot: initial` copies the tables' rows, then streams their changes from the
  replication slot made before the copy, so nothing is missed.
- While it copies, the stream's lag is the rows left to copy, by the tables' row estimates
  (`pg_class.reltuples`; a table never analyzed counts 0), and the log says when the copy
  starts, about how many rows it has, and when it ends. The stream's page and lag alerts
  show it like any other lag.
- The Run panel (on the Ingestion page after **Create**, and on the pipeline's Run tab)
  shows the copy table by table: rows read against the table's estimate, **Waiting** for a
  table not reached yet, and **Done** once every row of the table is in the destination.
  `GET /v1/streams/{pipeline}` on the engine has the same as `copy`:

  ```json
  "copy": [
    {"table": "public.orders", "estimate": 1200, "copied": 1200, "done": true},
    {"table": "public.customers", "estimate": null, "copied": 310, "done": false}
  ]
  ```

  The list stays until the stream restarts; a restart after the copy finished copies
  nothing and has none.
- The slot moves on only after the destination committed a batch: after a stop, the sync
  continues from the last change it wrote, and a change it repeats writes the same row.
- A column added in the source is added to the copy with its next change. `TRUNCATE` is not
  replicated.

See [stream services](../../production/stream-services.md#postgresql-changes) for the source and
the sink's mirror mode in detail.

### Adding a table later

The Ingestion page lists the syncs made there under **Syncs made here**. **Change tables** lists
the source's tables, those synced already marked; choose more and add them. The source
block gets the tables and the sink their keys. Then restart the sync (stop, start): the next
start copies only the added tables, then follows their changes with the others'; from
PostgreSQL the tables are added to the publication first. The tables synced already are not
copied again.

By hand: add the table to the source block's `tables` and its key to the sink's
`mirror.key` when keys are named by table, then restart.

### Taking a table out

**Change tables** on a sync lists its tables; **Take out** on a synced one removes it from
the source block's `tables` (and its key from the sink's), and a restart applies it. By
hand: remove it from `tables` and restart. From then on its changes are not
read; the destination's copy stays as it was. Named again later, the table is copied again
as it is then, so the changes made while it was out are in the destination, and then
followed.

## From MySQL

Choose **MySQL** as the source's database. The pipeline's source reads the binary log
instead of a replication slot:

```yaml
# source
connector_type: mysql
host: db.example.com
port: 3306
database: shop
user: replicator
password: "{{ mage_secret_var('sync_shop_source_password') }}"
tables: [shop.orders, shop.customers]
snapshot: initial
```

- The copy reads the binary log's position first, then the tables in one consistent
  snapshot, without a global lock; then the changes from that position. Copied rows and
  later changes write the same values, and decimals keep every digit in the copy.
- MySQL keeps no reader's position: the stream saves where it is in its own state once the
  destination committed, and a restart continues from there.
- See [stream services](../../production/stream-services.md#mysql-changes) for the source in detail.

## Into ClickHouse

Choose **ClickHouse** as the destination's database (HTTP, port 8123; TLS on 8443). Each
source table becomes a `ReplacingMergeTree` ordered by its key in the connection's database,
versioned by each change's commit time:

```sql
SELECT * FROM copy_orders FINAL   -- one row per key, deleted keys gone
```

- Read with `FINAL` until ClickHouse merges the parts: before a merge a key can have more
  than one row.
- A deleted row is deleted; keeping it with `_mage_deleted_at` is PostgreSQL only, as
  ClickHouse replaces whole rows and a PostgreSQL delete carries only the key.
- Decimals are `Decimal(76, 30)`, exact. See
  [stream services](../../production/stream-services.md#clickhouse) for the sink's mirror mode.
