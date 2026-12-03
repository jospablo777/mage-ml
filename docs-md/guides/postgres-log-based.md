# Copy a PostgreSQL table, then its changes

*Copy a PostgreSQL table with a LOG_BASED stream, then copy only its changes from the write-ahead log: updates, deletes and new rows.*

You build a data integration pipeline whose PostgreSQL source reads a table's changes
from the write-ahead log (a `LOG_BASED` stream). The first run copies the table; after you
change rows, the next run copies only the changes, with deleted rows marked. It takes about
ten minutes.

## Before you start

- MageML with the integrations: `uv pip install "mage-ml[integrations,postgres]"`. It
  installs the engine (`mage-service`, Linux x86_64 and aarch64, macOS on Apple silicon),
  which reads the log and writes PostgreSQL.
- Docker.

## 1. Start PostgreSQL with logical replication

```bash
docker run -d --name postgres -p 5432:5432 -e POSTGRES_PASSWORD=mage postgres:17 \
  -c wal_level=logical
sleep 5
docker exec postgres psql -U postgres -c "
  CREATE SCHEMA shop;
  CREATE SCHEMA copy;
  CREATE TABLE shop.orders (id int PRIMARY KEY, note text, details text);
  INSERT INTO shop.orders SELECT n, 'order ' || n, repeat('d', 3000)
    FROM generate_series(1, 50) n;
  CREATE PUBLICATION mage_pub FOR TABLE shop.orders;"
docker exec postgres psql -U postgres -c \
  "SELECT pg_create_logical_replication_slot('mage_slot', 'pgoutput')"
```

The slot keeps the log from now on until the pipeline confirms it has read it.

## 2. Build the pipeline

Start MageML (`PGPASSWORD=mage mage start changes_demo`), then follow
[How to build a data integration pipeline](data-integration-pipeline.md):

1. **New pipeline** → **Data integration**.
2. Source **PostgreSQL**, reading the schema `shop` through the slot and publication made
   above (`mage_slot` and `mage_pub` are the defaults):

```yaml
   database: postgres
   host: localhost
   port: 5432
   username: postgres
   password: "{{ env_var('PGPASSWORD') }}"
   schema: shop
   replication_slot: mage_slot
   publication_name: mage_pub
   ```

   Select the stream `orders` and choose **LOG_BASED** as its replication method.
3. Destination **PostgreSQL**, writing the schema `copy`:

```yaml
   database: postgres
   host: localhost
   port: 5432
   username: postgres
   password: "{{ env_var('PGPASSWORD') }}"
   schema: copy
   ```

## 3. Run it: the table

Run the pipeline once (**Run@once** in its triggers). The first run reads the table and
bookmarks the slot's position; `copy.orders` has the 50 rows.

## 4. Change rows, run it again: the changes

```bash
docker exec postgres psql -U postgres -c "
  UPDATE shop.orders SET note = 'changed' WHERE id = 1;
  DELETE FROM shop.orders WHERE id = 2;
  INSERT INTO shop.orders VALUES (51, 'new', 'x');"
```

Run the pipeline again. The source block's logs say `Read the log up to ...`: it read
the three changes and stopped at the end of the log, without waiting.

## 5. Check the copy

```bash
docker exec postgres psql -U postgres -c "
  SELECT id, note, length(details), _mage_deleted_at IS NOT NULL AS deleted
  FROM copy.orders WHERE id IN (1, 2, 51) ORDER BY id"
```

Row 1 has `changed`, with its 3,000-character `details` (PostgreSQL leaves an unchanged
long value out of the log; the source read it from the table). Row 2 is marked `deleted`,
its values kept. Row 51 is new. The table has 51 rows.

## Clean up

```bash
docker rm -f postgres
```

A slot that no pipeline reads keeps the log on the server: drop it
(`SELECT pg_drop_replication_slot('mage_slot')`) when you stop syncing.

## Next

- [PostgreSQL source: how log-based replication works](../data-integrations/sources/postgresql.md#how-log-based-replication-works):
  keys, `REPLICA IDENTITY`, reconnection.
- [Faster PostgreSQL syncs on the Rust engine](postgres-rust-destination.md).
