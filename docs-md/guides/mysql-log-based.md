# Copy a MySQL table, then its changes

*Copy a MySQL table with a LOG_BASED stream, then copy only its changes from the binary log: updates, deletes and new rows.*

You build a data integration pipeline whose MySQL source reads a table's changes from the
binary log (a `LOG_BASED` stream). The first run copies the table. After you change rows,
the next run copies only the changes, with deleted rows marked. It takes about ten minutes.

## Before you start

- MageML with the integrations: `uv pip install "mage-ml[integrations,mysql]"`. It
  installs the engine (`mage-service`, Linux x86_64 and aarch64, macOS on Apple silicon),
  which reads the binary log and writes MySQL.
- Docker.

## 1. Start MySQL with full row metadata

```bash
docker run -d --name mysql -p 3306:3306 -e MYSQL_ROOT_PASSWORD=mage mysql:8.4 \
  --binlog-row-metadata=FULL
sleep 20
docker exec -e MYSQL_PWD=mage mysql mysql -uroot -e "
  CREATE DATABASE shop;
  CREATE DATABASE copy;
  CREATE TABLE shop.orders (id INT PRIMARY KEY, note VARCHAR(40), amount DECIMAL(10, 2));
  INSERT INTO shop.orders WITH RECURSIVE n (i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n
    WHERE i < 50) SELECT i, CONCAT('order ', i), i * 1.25 FROM n;"
```

MySQL 8 writes the binary log with `binlog_format=ROW` and `binlog_row_image=FULL` by
default. `binlog_row_metadata=FULL` adds the column names, which the source needs.

## 2. Build the pipeline

Start MageML (`MYSQL_PASSWORD=mage mage start changes_demo`), then follow
[How to build a data integration pipeline](data-integration-pipeline.md):

1. **New pipeline** → **Data integration**.
2. Source **MySQL**, reading the database `shop`:

   ```yaml
   database: shop
   host: 127.0.0.1
   port: 3306
   username: root
   password: "{{ env_var('MYSQL_PASSWORD') }}"
   ```

   Select the stream `orders` and choose **LOG_BASED** as its replication method.
3. Destination **MySQL**, writing into the database `copy`:

   ```yaml
   database: copy
   host: 127.0.0.1
   port: 3306
   username: root
   password: "{{ env_var('MYSQL_PASSWORD') }}"
   table: orders
   ```

## 3. Run it: the table

Run the pipeline once (**Run@once** in its triggers). The first run reads the table and
bookmarks where the binary log ended before it. `copy.orders` has the 50 rows.

## 4. Change rows, run it again: the changes

```bash
docker exec -e MYSQL_PWD=mage mysql mysql -uroot -e "
  UPDATE shop.orders SET note = 'changed' WHERE id = 1;
  DELETE FROM shop.orders WHERE id = 2;
  INSERT INTO shop.orders VALUES (51, 'new', 9.99);"
```

Run the pipeline again. The source block's logs say `Reading the binary log of orders from
binlog.000002:...`: it read the three changes and stopped where the log ended when the run
began.

## 5. Check the copy

```bash
docker exec -e MYSQL_PWD=mage mysql mysql -uroot -e "
  SELECT id, note, amount, _mage_deleted_at IS NOT NULL AS deleted
  FROM copy.orders WHERE id IN (1, 2, 51) ORDER BY id"
```

Row 1 has `changed`. Row 2 is marked `deleted`, its values kept. Row 51 is new. The table
has 51 rows.

## Clean up

```bash
docker rm -f mysql
```

## Next

- [MySQL source: log-based replication](../data-integrations/sources/mysql.md#log-based-replication):
  the bookmark, what the server needs, what is refused.
- [Copy a MySQL table with the engine](mysql-rust-sync.md).
