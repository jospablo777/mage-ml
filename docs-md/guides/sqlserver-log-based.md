# Copy a SQL Server table, then its changes

*Copy a SQL Server table into PostgreSQL with a LOG_BASED stream, then copy only its changes from change data capture: updates, deletes and new rows.*

You copy a SQL Server table into PostgreSQL with a `LOG_BASED` stream. The first run reads
the table. Later runs read its changes from SQL Server's change data capture (CDC):
changed rows are updated by their key, and deleted rows are marked. It takes about fifteen
minutes.

## Before you start

- MageML with the integrations: `uv pip install "mage-ml[integrations]"`. It installs the
  engine (`mage-service`, Linux x86_64 and aarch64, macOS on Apple silicon), which runs the
  SQL Server source and the PostgreSQL destination. No ODBC driver is needed.
- A SQL Server with SQL Server Agent running, which runs CDC's capture job. Below, the
  `mssql/server` image with Agent on, on an x86_64 machine (it does not run on Apple
  silicon; use a SQL Server elsewhere there). Azure SQL Database and Azure SQL Managed
  Instance run CDC's jobs themselves.
- Docker, and `pymssql` to run the SQL: `uv pip install pymssql`.

## 1. Start the servers, turn CDC on, fill a table

```bash
docker run -d --name sqlserver -p 1433:1433 -e ACCEPT_EULA=Y -e MSSQL_PID=Developer \
  -e MSSQL_SA_PASSWORD=Mage_tutorial_123 -e MSSQL_AGENT_ENABLED=true \
  mcr.microsoft.com/mssql/server:2022-latest
docker run -d --name postgres -p 5432:5432 -e POSTGRES_PASSWORD=postgres postgres:17
sleep 30
python - <<'PY'
import pymssql

admin = pymssql.connect(server='127.0.0.1', port='1433', user='sa',
                        password='Mage_tutorial_123', database='master', autocommit=True)
admin.cursor().execute('CREATE DATABASE shop')
shop = pymssql.connect(server='127.0.0.1', port='1433', user='sa',
                       password='Mage_tutorial_123', database='shop', autocommit=True)
cursor = shop.cursor()
cursor.execute('EXEC sys.sp_cdc_enable_db')
cursor.execute('CREATE TABLE dbo.orders (id INT PRIMARY KEY, status NVARCHAR(20), '
               'amount DECIMAL(10, 2))')
cursor.executemany('INSERT INTO dbo.orders VALUES (%d, %s, %s)',
                   [(i, 'placed', f'{i * 1.25:.2f}') for i in range(1, 101)])
cursor.execute("EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', "
               "@source_name = N'orders', @role_name = NULL")
PY
```

`sp_cdc_enable_table` makes the table's capture instance, `dbo_orders`. From then on,
Agent's capture job copies each change into it.

## 2. Build the pipeline

Start MageML (`mage start sqlserver_changes`), then follow
[How to build a data integration pipeline](data-integration-pipeline.md):

1. **New pipeline** → **Data integration**.
2. Source **MSSQL**:

   ```yaml
   host: 127.0.0.1
   port: 1433
   database: shop
   schema: dbo
   username: sa
   password: Mage_tutorial_123
   encrypt: true
   ```

   Select the stream `orders` and choose **LOG_BASED** as its replication method.
3. Destination **PostgreSQL**, writing the table `orders` of the schema `public`:

   ```yaml
   database: postgres
   host: 127.0.0.1
   port: 5432
   username: postgres
   password: postgres
   schema: public
   table: orders
   ```

## 3. Run it: the table

Run the pipeline once (**Run@once** in its triggers). The first run reads where CDC's log
ends, reads the table, and bookmarks that position: `public.orders` has the 100 orders.

## 4. Change orders, run it again: the changes

```bash
python - <<'PY'
import pymssql

shop = pymssql.connect(server='127.0.0.1', port='1433', user='sa',
                       password='Mage_tutorial_123', database='shop', autocommit=True)
cursor = shop.cursor()
cursor.execute("UPDATE dbo.orders SET status = N'shipped' WHERE id = 7")
cursor.execute('DELETE FROM dbo.orders WHERE id = 8')
cursor.execute("INSERT INTO dbo.orders VALUES (101, N'placed', 126.25)")
PY
sleep 10
```

The capture job reads the log every few seconds. Run the pipeline again: the source block's
logs say `Reading the changes of orders from change data capture (dbo_orders)`, and it
reads the three changes.

## 5. Check the table

```bash
docker exec postgres psql -U postgres -c "
  SELECT id, status, _mage_deleted_at IS NOT NULL AS deleted
  FROM public.orders WHERE id IN (7, 8, 101) ORDER BY id"
```

Order 7 is `shipped`. Order 8 is marked `deleted`, its values kept. Order 101 is new. The
table has 101 rows.

## Clean up

```bash
docker rm -f sqlserver postgres
```

## Next

- [MSSQL source: log-based replication](../data-integrations/sources/mssql.md#log-based-replication):
  the bookmark, what is refused.
- [Copy a SQL Server table into PostgreSQL](sqlserver-to-postgres.md) by a replication
  key.
